"use strict";

const orderStatus = document.getElementById("order-status");
const experimentStatus = document.getElementById("experiment-status");
const experimentButtons = [...document.querySelectorAll("[data-scenario]")];
const databaseDemo = document.getElementById("database-demo");
const databaseWriteStatus = document.getElementById("database-write-status");
const databaseReadStatus = document.getElementById("database-read-status");
const databaseOrderList = document.getElementById("database-orders");
const refreshButton = document.getElementById("order-refresh");
const batchButton = document.getElementById("order-batch");
let recentOrderIds = [];

async function submit(path, payload) {
  const response = await fetch(path, {
    method: "POST",
    headers: {"Content-Type": "application/json"},
    body: JSON.stringify(payload),
  });
  const result = await response.json();
  if (!response.ok) {
    const error = new Error(result.error || "Запрос не выполнен.");
    error.result = result;
    throw error;
  }
  return result;
}

function showStatus(element, message, error = false) {
  element.hidden = false;
  element.dataset.error = String(error);
  element.textContent = message;
}

async function refreshOrders() {
  refreshButton.disabled = true;
  try {
    const response = await fetch("/orders", {cache: "no-store"});
    const result = await response.json();
    if (!response.ok) throw new Error(result.error || "Не удалось прочитать заказы.");
    const rows = result.slice(0, 5).map(order => {
      const row = document.createElement("li");
      row.textContent = `${order.order_id} · ${order.product_name} · ${order.quantity} шт.`;
      return row;
    });
    databaseOrderList.replaceChildren(...rows);
    const readIds = new Set(result.map(order => order.order_id));
    const visible = recentOrderIds.filter(id => readIds.has(id)).length;
    const comparison = recentOrderIds.length ? ` Последняя запись или серия видна в списке: ${visible} из ${recentOrderIds.length}.` : "";
    showStatus(databaseReadStatus, `Получено заказов: ${result.length}.${comparison}`);
  } catch (error) {
    databaseOrderList.replaceChildren();
    showStatus(databaseReadStatus, error.message, true);
  } finally {
    refreshButton.disabled = false;
  }
}

for (const button of document.querySelectorAll("[data-product]")) {
  button.addEventListener("click", async () => {
    const status = databaseDemo?.contains(button) ? databaseWriteStatus : orderStatus;
    button.disabled = true;
    try {
      const order = await submit("/orders", {product_id: button.dataset.product});
      const delivery = order.kafka;
      const message = `Заказ ${order.order_id} оформлен: ${order.product_name}.`;
      const details = delivery ? ` Топик ${delivery.topic}, партиция ${delivery.partition}, offset ${delivery.offset}.` : "";
      showStatus(status, message + details);
      if (databaseDemo) {
        recentOrderIds = [order.order_id];
        await refreshOrders();
      }
    } catch (error) {
      showStatus(status, error.message, true);
      if (databaseDemo && error.result?.persisted) {
        recentOrderIds = [error.result.order_id];
        await refreshOrders();
      }
    } finally {
      button.disabled = false;
    }
  });
}

if (databaseDemo) {
  refreshButton.addEventListener("click", refreshOrders);
  refreshOrders();
}

if (batchButton) {
  batchButton.addEventListener("click", async () => {
    batchButton.disabled = true;
    try {
      const result = await submit("/orders/batch", {product_id: batchButton.dataset.batchProduct, count: 12});
      recentOrderIds = result.order_ids;
      showStatus(databaseWriteStatus, `Записано заказов: ${recentOrderIds.length}. Последний · ${recentOrderIds.at(-1)}.`);
    } catch (error) {
      recentOrderIds = error.result?.order_ids ?? [];
      if (error.result?.persisted) recentOrderIds.push(error.result.order_id);
      const written = recentOrderIds.length ? ` Записано в серии: ${recentOrderIds.length}.` : "";
      showStatus(databaseWriteStatus, error.message + written, true);
    } finally {
      await refreshOrders();
      batchButton.disabled = false;
    }
  });
}

function disableExperiments(disabled) {
  experimentButtons.forEach(button => { button.disabled = disabled; });
}

for (const button of experimentButtons) {
  button.addEventListener("click", async () => {
    disableExperiments(true);
    try {
      const result = await submit("/orders/load", {scenario: button.dataset.scenario});
      showStatus(experimentStatus, `Серия запросов запущена на ${result.duration_seconds} с.`);
      setTimeout(() => {
        showStatus(experimentStatus, "Серия завершена. Результаты можно посмотреть в системах мониторинга.");
        disableExperiments(false);
      }, (result.duration_seconds + 2) * 1000);
    } catch (error) {
      showStatus(experimentStatus, error.message, true);
      disableExperiments(false);
    }
  });
}
