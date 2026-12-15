"use strict";

const orderStatus = document.getElementById("order-status");
const experimentStatus = document.getElementById("experiment-status");
const experimentButtons = [...document.querySelectorAll("[data-scenario]")];

async function submit(path, payload) {
  const response = await fetch(path, {
    method: "POST",
    headers: {"Content-Type": "application/json"},
    body: JSON.stringify(payload),
  });
  const result = await response.json();
  if (!response.ok) throw new Error(result.error || "Запрос не выполнен.");
  return result;
}

function showStatus(element, message, error = false) {
  element.hidden = false;
  element.dataset.error = String(error);
  element.textContent = message;
}

for (const button of document.querySelectorAll("[data-product]")) {
  button.addEventListener("click", async () => {
    button.disabled = true;
    try {
      const order = await submit("/orders", {product_id: button.dataset.product});
      const delivery = order.kafka;
      const message = `Заказ ${order.order_id} оформлен: ${order.product_name}.`;
      const details = delivery ? ` Топик ${delivery.topic}, партиция ${delivery.partition}, offset ${delivery.offset}.` : "";
      showStatus(orderStatus, message + details);
    } catch (error) {
      showStatus(orderStatus, error.message, true);
    } finally {
      button.disabled = false;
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
