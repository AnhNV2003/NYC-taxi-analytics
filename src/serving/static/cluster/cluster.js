"use strict";

const byId = (id) => document.getElementById(id);
const form = byId("node-form");
const save = byId("save");
const dialog = byId("remove-dialog");
let roles = {};
let nodes = [];
let editing = null;
let removing = null;
let ready = false;
let busy = false;
const formatTime = new Intl.DateTimeFormat("vi-VN", { dateStyle: "short", timeStyle: "short" });
const statusNames = {
  reachable: "Truy cập được",
  unreachable: "Không truy cập được",
  unsupported: "Chưa có cổng kiểm tra",
};

async function request(path, method = "GET", data) {
  const options = { method };
  if (data) {
    options.headers = { "Content-Type": "application/json" };
    options.body = JSON.stringify(data);
  }
  const response = await fetch("/api/" + path, options);
  if (response.status === 204) return;
  const body = await response.json();
  if (response.ok) return body;
  const detail = body.detail;
  if (typeof detail === "string") throw new Error(detail);
  if (Array.isArray(detail)) {
    const error = detail[0];
    if (error.loc.includes("roles")) throw new Error("Chọn ít nhất một vai trò.");
    if (error.loc.includes("hostname")) {
      throw new Error("Kiểm tra hostname. Chỉ dùng chữ, số, dấu gạch ngang và dấu chấm.");
    }
    if (error.loc.includes("address")) throw new Error("Nhập IP Tailscale hoặc IP nội bộ hợp lệ.");
  }
  throw new Error("Không thể xử lý yêu cầu.");
}

function message(id, text = "", error = false) {
  const element = byId(id);
  if (id !== "inventory-message") element.hidden = !text;
  element.textContent = text;
  element.dataset.error = error;
}

function setBusy(value) {
  busy = value;
  save.disabled = busy || !ready;
  byId("cancel").disabled = busy;
  byId("nodes").querySelectorAll("button").forEach((button) => { button.disabled = busy; });
}

function roleInputs() {
  const labels = Object.entries(roles).map(([role, name]) => {
    const label = document.createElement("label");
    label.className = "role";
    const input = document.createElement("input");
    input.type = "checkbox";
    input.name = "roles";
    input.value = role;
    label.append(input, name);
    return label;
  });
  byId("roles").replaceChildren(...labels);
}

function element(tag, text, className) {
  const item = document.createElement(tag);
  if (text) item.textContent = text;
  if (className) item.className = className;
  return item;
}

function action(label, node, callback) {
  const button = element("button", label, "button button-quiet");
  if (callback === checkNode) button.classList.add("button-check");
  button.type = "button";
  button.dataset.nodeId = node.id;
  button.disabled = busy;
  button.setAttribute("aria-label", label + " " + node.hostname);
  button.addEventListener("click", () => callback(node));
  return button;
}

function masterRow(node) {
  const item = element("li", "", "node");
  const info = element("div");
  const name = element("h3", node.hostname);
  name.append(" ", element("span", "Master", "master-mark"));
  info.append(name, element("p", node.address || "Máy quản lý cục bộ"));
  const details = element("details", "", "master-services");
  details.append(element("summary", "Dịch vụ trên master"));
  const chips = element("div", "", "chips");
  chips.append(element("span", "Web quản lý cụm", "chip"));
  for (const role of node.roles) chips.append(element("span", roles[role], "chip"));
  details.append(chips);
  item.append(info, details);
  return item;
}

function row(node) {
  if (node.kind === "master") return masterRow(node);
  const item = element("li", "", "node");
  const info = element("div");
  const chips = element("div", "", "chips");
  info.append(element("h3", node.hostname), element("p", node.address));
  if (node.health) {
    info.append(element("p", "Kiểm tra lần cuối · " + formatTime.format(new Date(node.health.checked_at)), "check-time"));
    for (const check of node.health.checks) {
      const port = check.port === null ? "" : " :" + check.port;
      const chip = element("span", roles[check.role] + port + " · " + statusNames[check.status], "chip");
      chip.dataset.status = check.status;
      chips.append(chip);
    }
  } else {
    info.append(element("p", "Chưa kiểm tra", "check-time"));
    for (const role of node.roles) chips.append(element("span", roles[role], "chip"));
  }
  info.append(chips);
  const actions = element("div", "", "node-actions");
  actions.append(
    action("Kiểm tra", node, checkNode),
    action("Sửa", node, beginEdit),
    action("Xóa", node, confirmRemove),
  );
  item.append(info, actions);
  return item;
}

function render() {
  const master = nodes.find(({ kind }) => kind === "master");
  const workers = nodes.filter(({ kind }) => kind !== "master");
  byId("count").textContent = workers.length;
  byId("nodes").replaceChildren(...[master, ...workers].filter(Boolean).map(row));
  byId("inventory-empty").hidden = workers.length > 0;
  message("inventory-message");
}

function resetForm() {
  editing = null;
  form.reset();
  byId("form-title").textContent = "Đăng ký máy";
  byId("save-label").textContent = "Lưu đăng ký";
  byId("cancel").hidden = true;
}

function beginEdit(node) {
  editing = node.id;
  form.elements.hostname.value = node.hostname;
  form.elements.address.value = node.address;
  form.querySelectorAll("[name=roles]").forEach((input) => {
    input.checked = node.roles.includes(input.value);
  });
  byId("form-title").textContent = "Chỉnh sửa máy";
  byId("save-label").textContent = "Lưu thay đổi";
  byId("cancel").hidden = false;
  message("form-message");
  form.elements.hostname.focus();
}

async function checkNode(node) {
  setBusy(true);
  message("inventory-message", "Đang kiểm tra " + node.hostname + "…");
  try {
    const checked = await request("nodes/" + node.id + "/check", "POST");
    nodes = nodes.map((entry) => entry.id === checked.id ? checked : entry);
    render();
    message("inventory-message", "Đã kiểm tra " + node.hostname + ".");
  } catch (error) {
    message("inventory-message", error.message, true);
  } finally {
    setBusy(false);
    byId("nodes").querySelector("button[data-node-id='" + node.id + "']")?.focus();
  }
}

function confirmRemove(node) {
  removing = node;
  byId("remove-description").textContent = "Xóa " + node.hostname + " và các vai trò đã gán khỏi danh bạ.";
  dialog.returnValue = "";
  dialog.showModal();
}

dialog.addEventListener("close", async () => {
  if (dialog.returnValue !== "remove" || !removing) return;
  const node = removing;
  removing = null;
  setBusy(true);
  try {
    await request("nodes/" + node.id, "DELETE");
    nodes = nodes.filter(({ id }) => id !== node.id);
    if (editing === node.id) {
      resetForm();
      message("form-message");
    }
    render();
    message("inventory-message", "Đã xóa đăng ký của " + node.hostname + ".");
  } catch (error) {
    message("inventory-message", error.message, true);
  } finally {
    setBusy(false);
    byId("inventory-title").focus();
  }
});

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  if (busy || !ready) return;
  const fields = new FormData(form);
  const selectedRoles = fields.getAll("roles");
  if (!selectedRoles.length) {
    message("form-message", "Chọn ít nhất một vai trò.", true);
    form.querySelector("[name=roles]").focus();
    return;
  }
  const payload = {
    hostname: fields.get("hostname"),
    address: fields.get("address"),
    roles: selectedRoles,
  };
  message("form-message");
  setBusy(true);
  try {
    const node = editing
      ? await request("nodes/" + editing, "PUT", payload)
      : await request("nodes", "POST", payload);
    const success = editing ? "Đã cập nhật " : "Đã đăng ký ";
    nodes = editing ? nodes.map((entry) => entry.id === node.id ? node : entry) : [node, ...nodes];
    resetForm();
    render();
    message("form-message", success + node.hostname + ".");
  } catch (error) {
    message("form-message", error.message, true);
  } finally {
    setBusy(false);
  }
});

byId("cancel").addEventListener("click", () => {
  resetForm();
  message("form-message");
  form.elements.hostname.focus();
});

async function load() {
  byId("retry").hidden = true;
  message("inventory-message", "Đang tải danh sách…");
  try {
    [roles, nodes] = await Promise.all([request("roles"), request("nodes")]);
    ready = true;
    roleInputs();
    render();
    setBusy(false);
  } catch {
    message("inventory-message", "Không tải được danh bạ máy.", true);
    byId("retry").hidden = false;
  }
}

byId("retry").addEventListener("click", load);
load();
