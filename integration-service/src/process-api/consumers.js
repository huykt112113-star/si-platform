// ============================================================
//  CAC CONSUMER - nghe su kien va lam viec cua minh
//  Chung chay SONG SONG, khong doi nhau.
// ============================================================

const systemApi = require('../system-api');
const orders = require('./orders');

async function registerAll(messaging) {

  // --- Consumer 1: TMS tao van don ---
  await messaging.consume('tms.order-created', 'order.created', async (data, event) => {
    const address = data.address || data.shippingAddress;
    const shipment = await systemApi.createShipment(data.orderId, address, data.items);

    orders.updateStatus(data.orderId, 'COMPLETED', {
      shipmentId: shipment.shipmentId,
      trackingNo: shipment.trackingNo,
      carrier: shipment.carrier
    });

    console.log(`[tms] Da tao van don ${shipment.shipmentId} cho don ${data.orderId} (eventId=${event.eventId})`);
  });

  // --- Consumer 2: CRM cong diem thuong ---
  await messaging.consume('crm.order-created', 'order.created', async (data, event) => {
    // Quy doi diem thuong: 1 diem / 10.000 VND (toi thieu 1 diem)
    const points = Math.max(1, Math.floor((Number(data.totalAmount) || 0) / 10000));
    const loyalty = await systemApi.addLoyaltyPoints(data.customerId, points, data.orderId);

    const existingOrder = orders.getOrder(data.orderId);
    if (existingOrder) {
      orders.updateStatus(data.orderId, existingOrder.status, {
        loyaltyPointsAdded: points,
        loyaltyTransactionId: loyalty.transactionId
      });
    }

    console.log(`[crm] Da cong ${points} diem cho khach ${data.customerId} (don ${data.orderId}, eventId=${event.eventId})`);
  });

  // --- Consumer 3: tuy chon - gui thong bao cho khach ---
  // await messaging.consume('notify.order-created', 'order.created', async (data) => {
  //   console.log(`[notify] Da gui thong bao cho don ${data.orderId}`);
  // });
}

module.exports = { registerAll };
