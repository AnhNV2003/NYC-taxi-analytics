"use strict";

const byId = (id) => document.getElementById(id);
const REFRESH_MS = 10000;
let roles = {};
let nodes = [];
// trạng thái từng máy: hostname -> {checked_at, error, checks}
const status = {};
let watching = null;
let operations = [];
const formatTime = new Intl.DateTimeFormat("vi-VN", { dateStyle: "short", timeStyle: "medium" });
const levelNames = { ok: "Ổn", warn: "Cảnh báo", error: "Lỗi" };
const roleLevels = { running: "ok", unhealthy: "warn", stopped: "error" };
const actionNames = { start: "Bật", stop: "Tắt" };
const opStates = { running: "Đang chạy", succeeded: "Xong", failed: "Lỗi" };

async function request(path, method = "GET") {
  const response = await fetch("/api/" + path, { method });
  const body = await response.json();
  if (response.ok) return body;
  throw new Error(typeof body.detail === "string" ? body.detail : "Không thể xử lý yêu cầu.");
}

function element(tag, text, className) {
  const item = document.createElement(tag);
  if (text) item.textContent = text;
  if (className) item.className = className;
  return item;
}

function message(id, text = "", error = false) {
  byId(id).textContent = text;
  byId(id).dataset.error = error;
}

const ago = (iso) => iso ? formatTime.format(new Date(iso)) : "–";

/* ---- Điều hướng giữa các trang ---- */

function showView() {
  const view = (location.hash || "#overview").slice(1);
  const known = ["overview", "hosts", "operations"].includes(view) ? view : "overview";
  document.querySelectorAll(".view").forEach((section) => {
    section.hidden = section.dataset.view !== known;
  });
  document.querySelectorAll(".mast-link").forEach((link) => {
    link.toggleAttribute("aria-current", link.dataset.view === known);
  });
}
window.addEventListener("hashchange", showView);

/* ---- Tổng quan ---- */

function card(entry) {
  const item = element("article", "", "card");
  item.dataset.level = entry.level;
  const head = element("div", "", "card-head");
  head.append(element("h3", entry.name), element("span", levelNames[entry.level], "badge"));
  item.append(head, element("p", entry.detail, "card-detail"));
  if (entry.items?.length) {
    const list = element("ul", "", "card-items");
    for (const sub of entry.items) {
      const line = element("li");
      line.dataset.level = sub.level;
      line.append(element("span", sub.name), element("span", sub.detail, "muted"));
      list.append(line);
    }
    item.append(list);
  }
  return item;
}

async function loadOverview() {
  try {
    const data = await request("overview");
    byId("cards").replaceChildren(...data.cards.map(card));
    message("overview-time", "Cập nhật lúc " + ago(data.checked_at) + " · tự làm mới mỗi 10 giây");
  } catch {
    message("overview-time", "Không tải được tổng quan, sẽ thử lại.", true);
  }
}

/* ---- Danh sách máy ---- */

function button(label, handler, warn = false) {
  const item = element("button", label, "button button-quiet" + (warn ? " button-warn" : ""));
  item.type = "button";
  item.addEventListener("click", handler);
  return item;
}

function roleRow(node, role) {
  const row = element("div", "", "role-row");
  const check = status[node.hostname]?.checks.find((entry) => entry.role === role);
  const chip = element("span", roles[role] + (check ? " · " + check.state : ""), "chip");
  if (check) {
    chip.dataset.level = roleLevels[check.state] || "warn";
    chip.title = check.detail;
  }
  const buttons = element("div", "", "role-buttons");
  buttons.append(
    button("Bật", () => runAction(node, role, "start")),
    button("Tắt", () => runAction(node, role, "stop"), true),
  );
  row.append(chip, buttons);
  return row;
}

function hostRow(node) {
  const row = element("tr");
  const name = element("td");
  const kafka = node.kafka_node_id ? " · Kafka id " + node.kafka_node_id : "";
  name.append(element("strong", node.hostname), element("div", node.address + kafka, "mono"));
  const rolesCell = element("td");
  const list = element("div", "", "role-list");
  list.append(...node.roles.map((role) => roleRow(node, role)));
  rolesCell.append(list);
  const state = status[node.hostname];
  const checked = element("td", ago(state?.checked_at), "mono");
  if (state?.error) checked.append(element("div", state.error, "op-error"));
  const actions = element("td", "", "row-actions");
  actions.append(button("Kiểm tra", () => checkNode(node)));
  row.append(name, rolesCell, checked, actions);
  return row;
}

function renderNodes() {
  byId("count").textContent = nodes.length;
  byId("nodes").replaceChildren(...nodes.map(hostRow));
}

async function loadNodes() {
  try {
    ({ roles, nodes } = await request("nodes"));
    renderNodes();
    message("inventory-message");
  } catch {
    message("inventory-message", "Không tải được danh sách máy.", true);
  }
}

async function checkNode(node) {
  message("inventory-message", "Đang kiểm tra " + node.hostname + "…");
  try {
    status[node.hostname] = await request("nodes/" + node.hostname + "/status", "POST");
    renderNodes();
    message("inventory-message", "Đã kiểm tra " + node.hostname + ".");
  } catch (error) {
    message("inventory-message", error.message, true);
  }
}

byId("check-all").addEventListener("click", () => Promise.all(nodes.map(checkNode)));

async function runAction(node, role, action) {
  const text = actionNames[action] + " " + roles[role] + " trên " + node.hostname + "?";
  if (!window.confirm(text)) return;
  try {
    const result = await request(
      "nodes/" + node.hostname + "/roles/" + role + "/" + action, "POST",
    );
    openOperation(result.operation);
    loadOperations();
  } catch (error) {
    message("inventory-message", error.message, true);
  }
}

/* ---- Thao tác và log ---- */

function opRow(op) {
  const item = element("li", "", "op");
  item.dataset.state = op.state;
  const row = element("button", "", "op-button");
  row.type = "button";
  row.append(
    element("strong", actionNames[op.action] + " " + roles[op.role] + " · " + op.hostname),
    element("span", opStates[op.state] + " · " + ago(op.created_at), "muted"),
  );
  row.addEventListener("click", () => openOperation(op.id));
  item.append(row);
  return item;
}

async function loadOperations() {
  try {
    operations = await request("operations");
    byId("ops").replaceChildren(...operations.map(opRow));
    if (!operations.length) byId("ops").append(element("li", "Chưa có thao tác.", "muted"));
  } catch {
    byId("ops").replaceChildren(element("li", "Không tải được danh sách thao tác.", "muted"));
  }
}

function openOperation(id, focus = true) {
  if (focus) location.hash = "#operations";
  watching = { id, since: 0 };
  byId("log").textContent = "";
  pollLog();
}

async function pollLog() {
  if (!watching) return;
  const current = watching;
  try {
    const op = await request("operations/" + current.id + "?since=" + current.since);
    if (watching !== current) return;
    for (const entry of op.log) {
      byId("log").append(new Date(entry.at).toLocaleTimeString("vi-VN") + "  " + entry.line + "\n");
      current.since = entry.seq;
    }
    byId("log-meta").textContent = actionNames[op.action] + " " + roles[op.role] + " · "
      + op.hostname + " · " + opStates[op.state];
    byId("log").scrollTop = byId("log").scrollHeight;
    if (op.state === "running") {
      setTimeout(pollLog, 1500);
    } else {
      loadOperations();
      const node = nodes.find((entry) => entry.hostname === op.hostname);
      if (node) checkNode(node);
    }
  } catch (error) {
    byId("log-meta").textContent = error.message;
  }
}

/* ---- Khởi động ---- */

async function init() {
  showView();
  await Promise.all([loadOverview(), loadNodes(), loadOperations()]);
  // tiếp tục theo dõi thao tác đang chạy sau khi tải lại trang
  const running = operations.find((op) => op.state === "running");
  if (running) openOperation(running.id, false);
  setInterval(() => {
    if (document.hidden) return;
    loadOverview();
    loadOperations();
  }, REFRESH_MS);
}

init();
