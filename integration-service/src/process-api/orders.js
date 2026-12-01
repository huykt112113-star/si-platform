// ============================================================
//  TANG 2 - PROCESS API
//  Day la noi chua LOGIC NGHIEP VU.
//  No goi nhieu System API o tang duoi de hoan thanh mot nghiep vu.
// ============================================================

const systemApi = require('../system-api');
const messaging = require('../messaging');
const crypto = require('crypto');

// Luu tam trong bo nho. Co the chuyen sang PostgreSQL/Redis khi mo rong.
const orders = new Map();                 // orderId -> don hang
const idempotencyKeys = new Map();        // key -> orderId
const inFlightIdempotency = new Map();    // key -> Promise (chong 2 request song song cung key)

const DEFAULT_UNIT_PRICE = 150000;
const DEFAULT_ADDRESS = '123 Nguyen Van Linh, Da Nang';

/**
 * Tra ton kho - luong DONG BO.
 * Khach dang doi nen phai tra ket qua ngay.
 */
async function checkStock(sku) {
  return systemApi.getStock(sku);
}

/**
 * Hoan tac cac buoc da thuc hien (Saga Compensation):
 * - Huy van don (neu da tao)
 * - Hoan tien (neu da thu)
 * - Nha hang ve kho WMS (neu da giu)
 */
async function rollbackResources({ reservations = [], paymentId = null, shipmentId = null }) {
  if (shipmentId) {
    try {
      await systemApi.cancelShipment(shipmentId);
    } catch (err) {
      console.error(`[saga] Loi khi huy van don ${shipmentId}:`, err.message);
    }
  }

  if (paymentId) {
    try {
      await systemApi.refund(paymentId);
    } catch (err) {
      console.error(`[saga] Loi khi hoan tien ${paymentId}:`, err.message);
    }
  }

  for (const r of reservations) {
    try {
      await systemApi.releaseStock(r.reservationId);
    } catch (err) {
      console.error(`[saga] Loi khi tra hang reservationId=${r.reservationId}:`, err.message);
    }
  }
}

/**
 * Tao don hang - luong ket hop DONG BO (kiem kho, giu hang, thu tien)
 * va BAT DONG BO (phat su kien de TMS tao van don, CRM cong diem).
 */
async function createOrder({
  customerId,
  items,
  address,
  shippingAddress,
  totalAmount,
  paymentMethod = 'CARD',
  idempotencyKey,
  correlationId
}) {
  // --- Buoc 1: Chong trung bang Idempotency-Key (Scenario 3) ---
  if (idempotencyKey) {
    if (idempotencyKeys.has(idempotencyKey)) {
      const existingOrderId = idempotencyKeys.get(idempotencyKey);
      return orders.get(existingOrderId);
    }
    if (inFlightIdempotency.has(idempotencyKey)) {
      return inFlightIdempotency.get(idempotencyKey);
    }
  }

  const executeCreate = async () => {
    // Chuan hoa danh sach items theo Canonical Data Model
    const normalizedItems = items.map((item) => ({
      sku: String(item.sku || item.productId).trim(),
      quantity: Number(item.quantity ?? item.qty),
      unitPrice: item.unitPrice !== undefined ? Number(item.unitPrice) : DEFAULT_UNIT_PRICE
    }));

    // Gop tong so luong theo tung SKU de kiem tra ton kho chinh xac
    const requiredBySku = new Map();
    for (const item of normalizedItems) {
      requiredBySku.set(item.sku, (requiredBySku.get(item.sku) || 0) + item.quantity);
    }

    // --- Buoc 2: Kiem ton kho dong bo truoc khi giu hang ---
    for (const [sku, requiredQty] of requiredBySku.entries()) {
      const stock = await systemApi.getStock(sku);
      if (stock.availableStock < requiredQty) {
        throw new systemApi.SystemApiError(
          'INSUFFICIENT_STOCK',
          `San pham ${sku} chi con ${stock.availableStock}, khong du ${requiredQty}`,
          409,
          { sku, availableStock: stock.availableStock, requestedQuantity: requiredQty }
        );
      }
    }

    const orderId = 'ORD-' + crypto.randomBytes(4).toString('hex').toUpperCase();
    const finalAddress = (shippingAddress || address || DEFAULT_ADDRESS).trim();
    const calculatedAmount = totalAmount !== undefined
      ? Number(totalAmount)
      : normalizedItems.reduce((sum, item) => sum + item.quantity * item.unitPrice, 0);

    const reservations = [];
    let paymentId = null;

    try {
      // --- Buoc 3: Giu hang trong kho WMS (Saga buoc 1) ---
      for (const item of normalizedItems) {
        const rsv = await systemApi.reserveStock(item.sku, item.quantity, orderId);
        reservations.push(rsv);
      }

      // --- Buoc 4: Thu tien qua cong Payment neu co cau hinh PAYMENT_URL (Saga buoc 2) ---
      if (process.env.PAYMENT_URL) {
        const payment = await systemApi.charge(orderId, calculatedAmount, paymentMethod);
        paymentId = payment.paymentId;
      }

      // --- Buoc 5: Luu don voi trang thai PROCESSING ---
      const order = {
        orderId,
        customerId,
        items: normalizedItems,
        shippingAddress: finalAddress,
        totalAmount: calculatedAmount,
        reservations: reservations.map((r) => r.reservationId),
        paymentId,
        status: 'PROCESSING',
        createdAt: new Date().toISOString()
      };

      orders.set(orderId, order);
      if (idempotencyKey) {
        idempotencyKeys.set(idempotencyKey, orderId);
      }

      // --- Buoc 6: Phat su kien order.created sang RabbitMQ roi tra loi khach ngay ---
      await messaging.publish('order.created', {
        orderId,
        customerId,
        items: normalizedItems,
        address: finalAddress,
        shippingAddress: finalAddress,
        totalAmount: calculatedAmount,
        reservations: reservations.map((r) => r.reservationId),
        paymentId
      }, correlationId);

      return order;
    } catch (err) {
      // Neu bat ky buoc nao that bai (het hang giua chung, the bi tu choi 402, RabbitMQ sap),
      // tu dong hoan tac toan bo hang da giu va tien da thu.
      orders.delete(orderId);
      if (idempotencyKey) {
        idempotencyKeys.delete(idempotencyKey);
      }
      await rollbackResources({ reservations, paymentId });
      throw err;
    }
  };

  if (!idempotencyKey) {
    return executeCreate();
  }

  const promise = executeCreate().finally(() => {
    inFlightIdempotency.delete(idempotencyKey);
  });
  inFlightIdempotency.set(idempotencyKey, promise);
  return promise;
}

/**
 * Hoan tac mot don hang da tao (dung khi consumer xu ly that bai va day vao DLQ).
 */
async function compensateOrder(orderId, reason = 'Xu ly bat dong bo that bai') {
  const order = orders.get(orderId);
  if (!order || order.status === 'CANCELLED') return order || null;

  await rollbackResources({
    reservations: (order.reservations || []).map((id) => ({ reservationId: id })),
    paymentId: order.paymentId,
    shipmentId: order.shipmentId
  });

  return updateStatus(orderId, 'CANCELLED', { cancelReason: reason });
}

function getOrder(orderId) {
  return orders.get(orderId) || null;
}

function updateStatus(orderId, status, extra = {}) {
  const o = orders.get(orderId);
  if (!o) return null;
  Object.assign(o, { status, updatedAt: new Date().toISOString() }, extra);
  return o;
}

function allOrders() {
  return [...orders.values()];
}

module.exports = {
  checkStock,
  createOrder,
  compensateOrder,
  getOrder,
  updateStatus,
  allOrders
};
