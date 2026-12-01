// ============================================================
//  TANG 1 - SYSTEM API
//  Boc quanh tung he thong legacy. KHONG chua logic nghiep vu.
//  Nhiem vu duy nhat: goi he thong cu, roi DICH ten truong cua no
//  sang ten chuan cua nhom (Canonical Data Model - camelCase).
// ============================================================

const axios = require('axios');

const TIMEOUT = Number(process.env.HTTP_TIMEOUT_MS || 3000);
const LEGACY_API_KEY = process.env.LEGACY_API_KEY || process.env.API_KEY || 'legacy-secret-2019';

const http = axios.create({
  timeout: TIMEOUT,
  headers: {
    'X-API-Key': LEGACY_API_KEY
  }
});

// Loi chuan hoa - moi System API nem ra loi cung mot kieu
class SystemApiError extends Error {
  constructor(code, message, status = 502, details = {}) {
    super(message);
    this.code = code;
    this.status = status;
    this.details = details;
  }
}

// -------------------- WMS - quan ly kho --------------------

/**
 * Tra ton kho mot san pham.
 * WMS tra ve: ma_hang, ten_hang, so_luong_ton, so_luong_giu, kha_dung, kho, cap_nhat_luc
 * Dich sang Canonical Data Model cua nhom.
 */
async function getStock(sku) {
  try {
    const { data } = await http.get(`${process.env.WMS_URL}/api/v1/wms/inventory/${encodeURIComponent(sku)}`);

    return {
      sku: data.ma_hang,
      name: data.ten_hang,
      productName: data.ten_hang,
      availableStock: data.kha_dung,
      onHandStock: data.so_luong_ton,
      reservedStock: data.so_luong_giu,
      warehouseId: data.kho,
      createdAt: data.cap_nhat_luc
    };
  } catch (err) {
    if (err.response?.status === 404) {
      throw new SystemApiError('SKU_NOT_FOUND', `Khong tim thay san pham ${sku}`, 404, { sku });
    }
    if (err.response?.status === 401) {
      throw new SystemApiError('LEGACY_UNAUTHORIZED', 'WMS tu choi X-API-Key', 502, { service: 'wms' });
    }
    throw new SystemApiError('WMS_UNAVAILABLE', 'WMS khong phan hoi', 503, { sku });
  }
}

/**
 * Giu hang trong kho. Tra ve reservationId - PHAI LUU LAI de con hoan tac.
 */
async function reserveStock(sku, qty, orderId) {
  const quantity = Number(qty);
  try {
    const { data } = await http.post(`${process.env.WMS_URL}/api/v1/wms/reservations`, {
      sku,
      qty: quantity,
      orderId
    });

    return {
      reservationId: data.reservationId,
      sku: data.sku,
      quantity: data.qty,
      qty: data.qty,
      status: data.status
    };
  } catch (err) {
    const status = err.response?.status;
    if (status === 400) {
      throw new SystemApiError('INVALID_RESERVATION', err.response.data?.message || 'Thieu sku hoac qty', 400, { sku, quantity });
    }
    if (status === 404) {
      throw new SystemApiError('SKU_NOT_FOUND', `Khong tim thay san pham ${sku}`, 404, { sku });
    }
    if (status === 409) {
      throw new SystemApiError(
        'INSUFFICIENT_STOCK',
        `Khong du ton kho cho san pham ${sku}`,
        409,
        {
          sku,
          availableStock: err.response.data?.kha_dung,
          requestedQuantity: err.response.data?.yeu_cau ?? quantity
        }
      );
    }
    throw new SystemApiError('WMS_UNAVAILABLE', 'WMS khong phan hoi khi giu hang', 503, { sku, orderId });
  }
}

/**
 * Tra hang ve kho - dung cho buoc hoan tac (Saga compensation).
 */
async function releaseStock(reservationId) {
  try {
    const { data } = await http.delete(`${process.env.WMS_URL}/api/v1/wms/reservations/${encodeURIComponent(reservationId)}`);

    return {
      reservationId: data.reservationId,
      sku: data.sku,
      quantity: data.qty,
      status: data.status
    };
  } catch (err) {
    if (err.response?.status === 404) {
      throw new SystemApiError('RESERVATION_NOT_FOUND', `Khong tim thay phieu giu hang ${reservationId}`, 404, { reservationId });
    }
    throw new SystemApiError('WMS_UNAVAILABLE', 'WMS khong phan hoi khi tra hang', 503, { reservationId });
  }
}

// -------------------- TMS - van chuyen --------------------

/**
 * Tao van don.
 * CANH BAO: he thong TMS KHONG chong trung. Goi 2 lan cung orderId
 * se tao ra 2 van don khac nhau. Nhom phai tu chong trung o phia minh.
 */
async function createShipment(orderId, address, items = []) {
  const tmsItems = (Array.isArray(items) ? items : []).map((item) => ({
    sku: item.sku,
    qty: Number(item.quantity ?? item.qty ?? 1)
  }));

  try {
    const { data } = await http.post(`${process.env.TMS_URL}/api/v1/tms/shipments`, {
      orderId,
      address,
      items: tmsItems
    });

    return {
      shipmentId: data.shipmentId,
      orderId: data.orderId,
      carrier: data.carrier,
      trackingNo: data.trackingNo,
      status: data.status
    };
  } catch (err) {
    if (err.response?.status === 400) {
      throw new SystemApiError('INVALID_SHIPMENT', err.response.data?.msg || 'Thieu orderId khi tao van don', 400, { orderId });
    }
    throw new SystemApiError('TMS_UNAVAILABLE', 'TMS khong phan hoi khi tao van don', 503, { orderId });
  }
}

/**
 * Huy van don - dung cho buoc hoan tac.
 */
async function cancelShipment(shipmentId) {
  try {
    const { data } = await http.delete(`${process.env.TMS_URL}/api/v1/tms/shipments/${encodeURIComponent(shipmentId)}`);

    return {
      shipmentId: data.shipmentId,
      orderId: data.orderId,
      status: data.status
    };
  } catch (err) {
    if (err.response?.status === 404) {
      throw new SystemApiError('SHIPMENT_NOT_FOUND', `Khong tim thay van don ${shipmentId}`, 404, { shipmentId });
    }
    throw new SystemApiError('TMS_UNAVAILABLE', 'TMS khong phan hoi khi huy van don', 503, { shipmentId });
  }
}

// -------------------- CRM - khach hang --------------------

/**
 * Lay thong tin khach hang va dich sang Canonical Data Model.
 */
async function getCustomer(customerId) {
  try {
    const { data } = await http.get(`${process.env.CRM_URL}/api/v1/crm/customers/${encodeURIComponent(customerId)}`);

    return {
      customerId: data.id,
      customerName: data.hoTen,
      email: data.email,
      loyaltyPoints: data.diem,
      tier: data.hang
    };
  } catch (err) {
    if (err.response?.status === 404) {
      throw new SystemApiError('CUSTOMER_NOT_FOUND', `Khong tim thay khach hang ${customerId}`, 404, { customerId });
    }
    throw new SystemApiError('CRM_UNAVAILABLE', 'CRM khong phan hoi', 503, { customerId });
  }
}

/**
 * Cong diem thuong.
 * Gui vao ten truong "points", CRM tra ve "diem_hien_tai", "hang_thanh_vien", "giao_dich".
 */
async function addLoyaltyPoints(customerId, points, orderId) {
  try {
    const { data } = await http.put(`${process.env.CRM_URL}/api/v1/crm/customers/${encodeURIComponent(customerId)}/points`, {
      points: Number(points),
      orderId
    });

    return {
      customerId: data.customerId,
      loyaltyPoints: data.diem_hien_tai,
      tier: data.hang_thanh_vien,
      transactionId: data.giao_dich
    };
  } catch (err) {
    const status = err.response?.status;
    if (status === 404) {
      throw new SystemApiError('CUSTOMER_NOT_FOUND', `Khong tim thay khach hang ${customerId}`, 404, { customerId });
    }
    if (status === 400) {
      throw new SystemApiError('INVALID_POINTS', err.response.data?.message || 'So diem cong khong hop le', 400, { customerId, points });
    }
    throw new SystemApiError('CRM_UNAVAILABLE', 'CRM khong phan hoi khi cong diem', 503, { customerId, orderId });
  }
}

// -------------------- PAYMENT - thanh toan --------------------

/**
 * Thu tien don hang.
 * Dat PAYMENT_ALWAYS_FAIL=true trong compose de thu duong loi (402).
 */
async function charge(orderId, amount, method = 'CARD') {
  try {
    const { data } = await http.post(`${process.env.PAYMENT_URL}/api/v1/payments`, {
      orderId,
      amount: Number(amount),
      method
    });

    return {
      paymentId: data.paymentId,
      orderId: data.orderId,
      amount: data.amount,
      status: data.status
    };
  } catch (err) {
    const status = err.response?.status;
    if (status === 400) {
      throw new SystemApiError('INVALID_PAYMENT', err.response.data?.message || 'Thieu orderId hoac amount', 400, { orderId, amount });
    }
    if (status === 402) {
      throw new SystemApiError(
        'PAYMENT_DECLINED',
        err.response.data?.reason || 'Thanh toan bi tu choi',
        402,
        { orderId, retryable: Boolean(err.response.data?.retryable) }
      );
    }
    throw new SystemApiError('PAYMENT_UNAVAILABLE', 'Cong thanh toan khong phan hoi', 503, { orderId });
  }
}

/**
 * Hoan tien giao dich - dung cho buoc hoan tac (Saga compensation).
 */
async function refund(paymentId) {
  try {
    const { data } = await http.post(`${process.env.PAYMENT_URL}/api/v1/payments/${encodeURIComponent(paymentId)}/refund`);

    return {
      paymentId: data.paymentId,
      orderId: data.orderId,
      amount: data.amount,
      status: data.status
    };
  } catch (err) {
    if (err.response?.status === 404) {
      throw new SystemApiError('PAYMENT_NOT_FOUND', `Khong tim thay giao dich thanh toan ${paymentId}`, 404, { paymentId });
    }
    throw new SystemApiError('PAYMENT_UNAVAILABLE', 'Cong thanh toan khong phan hoi khi hoan tien', 503, { paymentId });
  }
}

// -------------------- Kiem tra suc khoe 4 he thong --------------------

async function checkLegacyHealth() {
  const targets = {
    wms: process.env.WMS_URL,
    tms: process.env.TMS_URL,
    crm: process.env.CRM_URL,
    payment: process.env.PAYMENT_URL
  };
  const result = {};
  await Promise.all(Object.entries(targets).map(async ([name, url]) => {
    try {
      await http.get(`${url}/health`, { timeout: 1500 });
      result[name] = 'UP';
    } catch {
      result[name] = 'DOWN';
    }
  }));
  return result;
}

module.exports = {
  SystemApiError,
  getStock, reserveStock, releaseStock,
  createShipment, cancelShipment,
  getCustomer, addLoyaltyPoints,
  charge, refund,
  checkLegacyHealth
};
