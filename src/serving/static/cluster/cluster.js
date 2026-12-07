"use strict";

const byId = (id) => document.getElementById(id);
const form = byId("node-form");
const save = byId("save");
const dialog = byId("remove-dialog");
const formFields = form.elements;
const probeButton = byId("read-ssh");
const budgetPanel = byId("resource-budget");
const mib = 2 ** 20;
const gib = 2 ** 30;
let roles = {};
let nodes = [];
let editing = null;
let removing = null;
let ready = false;
let busy = false;
let scan = null;
let fingerprint = null;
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
  if (id === "form-message") element.hidden = !text;
  element.textContent = text;
  element.dataset.error = error;
}

function setBusy(value) {
  busy = value;
  form.querySelectorAll("input, select").forEach((input) => { input.disabled = busy; });
  probeButton.disabled = busy || !ready;
  syncSave();
  byId("cancel").disabled = busy;
  byId("nodes").querySelectorAll("button").forEach((button) => { button.disabled = busy; });
}

function syncSave() {
  const existing = nodes.find(({ id }) => id === editing);
  const legacyEdit = existing && !existing.resource_profile
    && existing.address === formFields.address.value.trim()
    && !formFields.ssh_username.value.trim();
  const hasBudget = scan && Number(formFields.memory_mib.max) > 0;
  save.disabled = busy || !ready || (!hasBudget && !legacyEdit);
}

function showFingerprint(value, algorithm) {
  fingerprint = value;
  byId("ssh-key").hidden = !value;
  byId("fingerprint").textContent = value ? algorithm + " · " + value : "";
  probeButton.textContent = value ? "Xác nhận và đọc tài nguyên"
    : scan ? "Đọc lại qua SSH" : "Xem fingerprint SSH";
}

const toGiB = (bytes) => (bytes / gib).toLocaleString("vi-VN", { maximumFractionDigits: 2 }) + " GiB";

function selectDisk(value) {
  const disk = scan.ssh.resources.disks.find(({ mount }) => mount === formFields.disk_mount.value);
  const max = disk ? Math.floor(disk.available_bytes / gib) : 0;
  formFields.disk_gib.max = max;
  formFields.disk_gib.min = max ? 1 : 0;
  formFields.disk_gib.value = max ? Math.min(value || 20, max) : 0;
  byId("disk-summary").textContent = disk
    ? disk.mount + " · " + toGiB(disk.total_bytes) + " tổng · " + toGiB(disk.used_bytes)
      + " đã dùng · " + toGiB(disk.available_bytes) + " khả dụng"
    : "Chưa chọn điểm gắn SSD";
  byId("resource-max").textContent = "Tối đa " + scan.ssh.resources.cpu_count
    + " CPU logic, " + formFields.memory_mib.max + " MiB RAM và " + max
    + " GiB trên điểm gắn đã chọn.";
  syncSave();
}

function showResources(result, budget) {
  scan = result;
  const resources = result.ssh.resources;
  byId("cpu-summary").textContent = resources.cpu_count + " CPU logic · "
    + resources.cpu_used_pct.toLocaleString("vi-VN") + "% đang dùng";
  byId("memory-summary").textContent = toGiB(resources.memory_total_bytes) + " tổng · "
    + toGiB(resources.memory_total_bytes - resources.memory_available_bytes) + " đang dùng · "
    + toGiB(resources.memory_available_bytes) + " khả dụng";
  byId("measured-at").textContent = "Đo lúc " + formatTime.format(new Date(resources.measured_at));
  formFields.cpu_cores.max = resources.cpu_count;
  formFields.cpu_cores.value = Math.min(budget?.cpu_cores || 2, resources.cpu_count);
  formFields.memory_mib.max = Math.floor(resources.memory_available_bytes / mib);
  formFields.memory_mib.value = Math.min(budget?.memory_mib || 2048, Number(formFields.memory_mib.max));
  const options = resources.disks.map((disk) => {
    const option = document.createElement("option");
    option.value = disk.mount;
    option.textContent = disk.mount + " · còn " + toGiB(disk.available_bytes);
    option.disabled = disk.available_bytes < gib;
    return option;
  });
  const noDisk = document.createElement("option");
  noDisk.value = "";
  noDisk.textContent = "Không cấp dung lượng SSD";
  formFields.disk_mount.replaceChildren(...options, noDisk);
  const mount = budget?.disk_mount ?? "";
  if (budget && options.some((option) => option.value === mount && !option.disabled)) {
    formFields.disk_mount.value = mount;
  } else if (budget || !options.some((option) => !option.disabled)) {
    formFields.disk_mount.value = "";
  }
  budgetPanel.hidden = false;
  budgetPanel.disabled = false;
  selectDisk(budget?.disk_mount === formFields.disk_mount.value ? budget.disk_gib : undefined);
}

function clearScan() {
  scan = null;
  budgetPanel.hidden = true;
  budgetPanel.disabled = true;
  showFingerprint(null);
  message("ssh-message");
  syncSave();
}

function enteredBudget() {
  return {
    cpu_cores: formFields.cpu_cores.valueAsNumber,
    memory_mib: formFields.memory_mib.valueAsNumber,
    disk_gib: formFields.disk_gib.valueAsNumber,
    disk_mount: formFields.disk_mount.value || null,
  };
}

probeButton.addEventListener("click", async () => {
  if (busy) return;
  if (!formFields.address.reportValidity() || !formFields.ssh_port.reportValidity()) return;
  if (!formFields.ssh_port.value) {
    message("ssh-message", "Nhập cổng SSH.", true);
    formFields.ssh_port.focus();
    return;
  }
  const target = { address: formFields.address.value.trim(), port: formFields.ssh_port.valueAsNumber };
  const confirm = fingerprint;
  const previous = scan ? enteredBudget() : null;
  let payload = target;
  if (confirm) {
    const username = formFields.ssh_username.value.trim();
    const password = formFields.ssh_password.value;
    if (!username || !password) {
      message("ssh-message", "Nhập username và mật khẩu SSH.", true);
      (username ? formFields.ssh_password : formFields.ssh_username).focus();
      return;
    }
    payload = { ...target, username, password, fingerprint: confirm };
    formFields.ssh_password.value = "";
  }
  setBusy(true);
  message("ssh-message", confirm ? "Đang đọc tài nguyên…" : "Đang lấy fingerprint SSH…");
  try {
    if (confirm) {
      showResources(await request("ssh/resources", "POST", payload), previous);
      showFingerprint(null);
      message("ssh-message", "Đã đọc tài nguyên. Chọn mức cấp cho cụm.");
    } else {
      const key = await request("ssh/fingerprint", "POST", payload);
      const existing = nodes.find(({ id }) => id === editing);
      const saved = existing?.resource_profile;
      if (saved && existing.address === target.address && saved.port === target.port
          && saved.fingerprint !== key.fingerprint) {
        throw new Error("Fingerprint khác với khóa đã lưu. Kiểm tra máy phụ trước khi tiếp tục.");
      }
      showFingerprint(key.fingerprint, key.algorithm);
      message("ssh-message");
    }
  } catch (error) {
    if (confirm) showFingerprint(null);
    message("ssh-message", error.message, true);
  } finally {
    setBusy(false);
  }
});

for (const field of [formFields.address, formFields.ssh_port, formFields.ssh_username]) {
  field.addEventListener("input", clearScan);
}
formFields.disk_mount.addEventListener("change", () => selectDisk(formFields.disk_gib.valueAsNumber));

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
  const budget = node.resource_profile?.budget;
  if (budget) {
    info.append(element(
      "p", budget.cpu_cores + " CPU · " + budget.memory_mib + " MiB RAM · "
        + (budget.disk_mount ? budget.disk_gib + " GiB SSD tại " + budget.disk_mount : "0 GiB SSD"),
      "check-time",
    ));
  }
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
  clearScan();
  byId("form-title").textContent = "Đăng ký máy";
  byId("save-label").textContent = "Lưu đăng ký";
  byId("cancel").hidden = true;
}

function beginEdit(node) {
  resetForm();
  editing = node.id;
  form.elements.hostname.value = node.hostname;
  form.elements.address.value = node.address;
  form.querySelectorAll("[name=roles]").forEach((input) => {
    input.checked = node.roles.includes(input.value);
  });
  byId("form-title").textContent = "Chỉnh sửa máy";
  byId("save-label").textContent = "Lưu thay đổi";
  byId("cancel").hidden = false;
  const profile = node.resource_profile;
  if (profile) {
    formFields.ssh_username.value = profile.username;
    formFields.ssh_port.value = profile.port;
    showResources({ ssh: profile }, profile.budget);
    showFingerprint(null);
  }
  syncSave();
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
  if (save.disabled) return;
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
  if (scan) {
    payload.probe_id = scan.probe_id || null;
    payload.budget = enteredBudget();
  }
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
