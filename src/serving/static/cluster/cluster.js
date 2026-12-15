"use strict";

const byId = (id) => document.getElementById(id);
const form = byId("node-form");
const formFields = form.elements;
const save = byId("save");
const probeButton = byId("read-ssh");
const budgetPanel = byId("resource-budget");
const opDialog = byId("op-dialog");
const mib = 2 ** 20;
const gib = 2 ** 30;
const REFRESH_MS = 10000;
let roles = {};
let nodes = [];
let config = { ssh_key: false };
let busy = false;
let scan = null;
let fingerprint = null;
// mật khẩu chỉ giữ trong bộ nhớ trang tới khi gửi yêu cầu thêm máy
let sshPassword = null;
let planOk = false;
let pendingOp = null;
let watching = null;
let operations = [];
const formatTime = new Intl.DateTimeFormat("vi-VN", { dateStyle: "short", timeStyle: "medium" });
const levelNames = { ok: "Ổn", warn: "Cảnh báo", error: "Lỗi" };
const stateNames = {
  registered: "Chưa triển khai",
  deploying: "Đang triển khai",
  active: "Đang chạy",
  stale: "Cần triển khai lại",
  removing: "Đang gỡ",
  failed: "Lỗi",
};
const opKinds = { add: "Thêm máy", remove: "Gỡ máy", redeploy: "Triển khai lại" };
const opStates = { queued: "Chờ", running: "Đang chạy", succeeded: "Xong", failed: "Lỗi" };
const roleStatus = {
  reachable: "ok", running: "ok", up: "ok", healthy: "ok",
  unreachable: "error", down: "error", failed: "error", exited: "error",
};

class ApiError extends Error {
  constructor(text, blocking) {
    super(text);
    this.blocking = blocking;
  }
}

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
  if (typeof detail === "string") throw new ApiError(detail);
  if (detail?.blocking) throw new ApiError("Kế hoạch bị chặn.", detail.blocking);
  if (Array.isArray(detail)) {
    const error = detail[0];
    if (error.loc.includes("roles")) throw new ApiError("Chọn ít nhất một vai trò.");
    if (error.loc.includes("hostname")) {
      throw new ApiError("Kiểm tra hostname. Chỉ dùng chữ, số, dấu gạch ngang và dấu chấm.");
    }
    if (error.loc.includes("address")) throw new ApiError("Nhập IP Tailscale hoặc IP nội bộ hợp lệ.");
  }
  throw new ApiError("Không thể xử lý yêu cầu.");
}

function element(tag, text, className) {
  const item = document.createElement(tag);
  if (text) item.textContent = text;
  if (className) item.className = className;
  return item;
}

function message(id, text = "", error = false) {
  const target = byId(id);
  if (id === "form-message") target.hidden = !text;
  target.textContent = text;
  target.dataset.error = error;
}

function showBlocking(id, reasons) {
  const list = byId(id);
  list.replaceChildren(...(reasons || []).map((reason) => element("li", reason)));
  list.hidden = !reasons?.length;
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

/* ---- Wizard thêm máy ---- */

function step(number) {
  document.querySelectorAll(".steps li").forEach((item) => {
    const current = Number(item.dataset.step);
    item.dataset.state = current < number ? "done" : current === number ? "current" : "";
  });
}

function setBusy(value) {
  busy = value;
  form.querySelectorAll("input, select").forEach((input) => { input.disabled = busy; });
  probeButton.disabled = busy;
  byId("check-plan").disabled = busy;
  syncSave();
}

function syncSave() {
  save.disabled = busy || !scan || !planOk;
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
}

function showResources(result) {
  scan = result;
  const resources = result.ssh.resources;
  byId("cpu-summary").textContent = resources.cpu_count + " CPU logic · "
    + resources.cpu_used_pct.toLocaleString("vi-VN") + "% đang dùng";
  byId("memory-summary").textContent = toGiB(resources.memory_total_bytes) + " tổng · "
    + toGiB(resources.memory_total_bytes - resources.memory_available_bytes) + " đang dùng · "
    + toGiB(resources.memory_available_bytes) + " khả dụng";
  byId("measured-at").textContent = "Đo lúc " + formatTime.format(new Date(resources.measured_at));
  formFields.cpu_cores.max = resources.cpu_count;
  formFields.cpu_cores.value = Math.min(2, resources.cpu_count);
  formFields.memory_mib.max = Math.floor(resources.memory_available_bytes / mib);
  formFields.memory_mib.value = Math.min(2048, Number(formFields.memory_mib.max));
  const options = resources.disks.map((disk) => {
    const option = element("option", disk.mount + " · còn " + toGiB(disk.available_bytes));
    option.value = disk.mount;
    option.disabled = disk.available_bytes < gib;
    return option;
  });
  const noDisk = element("option", "Không cấp dung lượng SSD");
  noDisk.value = "";
  formFields.disk_mount.replaceChildren(...options, noDisk);
  if (!options.some((option) => !option.disabled)) formFields.disk_mount.value = "";
  budgetPanel.hidden = false;
  budgetPanel.disabled = false;
  byId("role-step").hidden = false;
  selectDisk();
  step(3);
}

function clearPlan() {
  planOk = false;
  showBlocking("add-blocking", []);
  syncSave();
}

function clearScan() {
  scan = null;
  sshPassword = null;
  budgetPanel.hidden = true;
  budgetPanel.disabled = true;
  byId("role-step").hidden = true;
  showFingerprint(null);
  message("ssh-message");
  clearPlan();
  step(1);
}

function enteredBudget() {
  return {
    cpu_cores: formFields.cpu_cores.valueAsNumber,
    memory_mib: formFields.memory_mib.valueAsNumber,
    disk_gib: formFields.disk_gib.valueAsNumber,
    disk_mount: formFields.disk_mount.value || null,
  };
}

const selectedRoles = () => [...form.querySelectorAll("[name=roles]:checked")].map((input) => input.value);

probeButton.addEventListener("click", async () => {
  if (busy) return;
  if (!formFields.address.reportValidity() || !formFields.ssh_port.reportValidity()) return;
  const target = { address: formFields.address.value.trim(), port: formFields.ssh_port.valueAsNumber || 22 };
  const confirm = fingerprint;
  let payload = target;
  if (confirm) {
    const username = formFields.ssh_username.value.trim();
    const password = formFields.ssh_password.value;
    if (!username || (!password && !config.ssh_key)) {
      message("ssh-message", "Nhập username và mật khẩu SSH.", true);
      (username ? formFields.ssh_password : formFields.ssh_username).focus();
      return;
    }
    payload = { ...target, username, fingerprint: confirm, password: password || null };
    sshPassword = password || null;
    formFields.ssh_password.value = "";
  }
  setBusy(true);
  message("ssh-message", confirm ? "Đang đọc tài nguyên…" : "Đang lấy fingerprint SSH…");
  try {
    if (confirm) {
      showResources(await request("ssh/resources", "POST", payload));
      showFingerprint(null);
      message("ssh-message", "Đã đọc tài nguyên. Chọn mức cấp và vai trò.");
    } else {
      const key = await request("ssh/fingerprint", "POST", payload);
      showFingerprint(key.fingerprint, key.algorithm);
      step(2);
      message("ssh-message");
    }
  } catch (error) {
    if (confirm) {
      showFingerprint(null);
      sshPassword = null;
    }
    message("ssh-message", error.message, true);
  } finally {
    setBusy(false);
  }
});

for (const field of [formFields.address, formFields.ssh_port, formFields.ssh_username]) {
  field.addEventListener("input", clearScan);
}
formFields.hostname.addEventListener("input", clearPlan);
formFields.disk_mount.addEventListener("change", () => selectDisk(formFields.disk_gib.valueAsNumber));

function roleInputs() {
  const labels = Object.entries(roles).map(([role, name]) => {
    const label = element("label", "", "role");
    const input = element("input");
    input.type = "checkbox";
    input.name = "roles";
    input.value = role;
    input.addEventListener("change", clearPlan);
    label.append(input, name);
    return label;
  });
  byId("roles").replaceChildren(...labels);
}

function registration() {
  return {
    hostname: formFields.hostname.value.trim(),
    address: formFields.address.value.trim(),
    roles: selectedRoles(),
  };
}

byId("check-plan").addEventListener("click", async () => {
  if (!formFields.hostname.reportValidity()) return;
  if (!selectedRoles().length) {
    message("form-message", "Chọn ít nhất một vai trò.", true);
    return;
  }
  setBusy(true);
  message("form-message");
  try {
    const { blocking } = await request("nodes/plan", "POST", registration());
    showBlocking("add-blocking", blocking);
    planOk = !blocking.length;
    message("form-message", planOk ? "Kế hoạch hợp lệ, có thể triển khai." : "Kế hoạch bị chặn:", !planOk);
    if (planOk) step(4);
  } catch (error) {
    message("form-message", error.message, true);
  } finally {
    setBusy(false);
  }
});

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  if (save.disabled) return;
  const payload = {
    ...registration(),
    probe_id: scan.probe_id,
    budget: enteredBudget(),
    password: sshPassword,
  };
  setBusy(true);
  try {
    const result = await request("nodes", "POST", payload);
    sshPassword = null;
    form.reset();
    clearScan();
    message("form-message", "Đã bắt đầu thêm " + result.node.hostname + ".");
    await loadNodes();
    openOperation(result.operation);
  } catch (error) {
    if (error.blocking) showBlocking("add-blocking", error.blocking);
    message("form-message", error.message, true);
  } finally {
    setBusy(false);
  }
});

byId("cancel").addEventListener("click", () => {
  form.reset();
  clearScan();
  message("form-message");
});

/* ---- Danh sách máy ---- */

function roleChips(node) {
  const chips = element("div", "", "chips");
  const checks = node.health?.checks || [];
  for (const role of node.roles) {
    const check = checks.find((entry) => entry.role === role);
    const text = roles[role] + (check ? " · " + check.status : "");
    const chip = element("span", text, "chip");
    if (check) {
      chip.dataset.level = roleStatus[check.status] || "warn";
      chip.title = (check.source === "ssh" ? "deploy.sh status" : "cổng " + (check.port ?? "–"))
        + (check.detail ? " · " + check.detail : "");
    }
    chips.append(chip);
  }
  return chips;
}

function nodeAction(label, handler, danger = false) {
  const button = element("button", label, "button button-quiet" + (danger ? " button-warn" : ""));
  button.type = "button";
  button.addEventListener("click", handler);
  return button;
}

function hostRow(node) {
  const row = element("tr");
  const name = element("td");
  name.append(element("strong", node.hostname), element("div", node.address || "cục bộ", "mono"));
  if (node.kind === "master") name.querySelector("strong").append(" ", element("span", "Master", "master-mark"));
  const state = element("td");
  const badge = element("span", stateNames[node.state] || node.state, "badge");
  badge.dataset.state = node.state;
  state.append(badge);
  const budget = node.resource_profile?.budget;
  const resources = element("td", budget
    ? budget.cpu_cores + " CPU · " + budget.memory_mib + " MiB"
      + (budget.disk_mount ? " · " + budget.disk_gib + " GiB" : "")
    : "–", "mono");
  const rolesCell = element("td");
  rolesCell.append(node.kind === "master" ? element("span", "Toàn bộ dịch vụ dev", "muted") : roleChips(node));
  const heartbeat = element("td", node.kind === "master" ? "–" : ago(node.heartbeat_at), "mono");
  const actions = element("td", "", "row-actions");
  if (node.kind !== "master") {
    actions.append(nodeAction("Kiểm tra", () => checkNode(node)));
    if (["failed", "stale", "registered", "active"].includes(node.state)) {
      actions.append(nodeAction("Triển khai lại", () => askOperation(node, "redeploy")));
    }
    actions.append(nodeAction("Gỡ máy", () => askOperation(node, "remove"), true));
    if (["failed", "registered"].includes(node.state)) {
      actions.append(nodeAction("Bỏ khỏi danh bạ", () => askOperation(node, "forget"), true));
    }
  }
  row.append(name, state, resources, rolesCell, heartbeat, actions);
  return row;
}

function renderNodes() {
  byId("count").textContent = nodes.filter(({ kind }) => kind !== "master").length;
  byId("nodes").replaceChildren(...nodes.map(hostRow));
}

async function loadNodes() {
  try {
    nodes = await request("nodes");
    renderNodes();
    message("inventory-message");
    byId("retry").hidden = true;
  } catch {
    message("inventory-message", "Không tải được danh bạ máy.", true);
    byId("retry").hidden = false;
  }
}

async function checkNode(node) {
  message("inventory-message", "Đang kiểm tra " + node.hostname + "…");
  try {
    const checked = await request("nodes/" + node.id + "/check", "POST");
    nodes = nodes.map((entry) => entry.id === checked.id ? checked : entry);
    renderNodes();
    message("inventory-message", "Đã kiểm tra " + node.hostname + ".");
  } catch (error) {
    message("inventory-message", error.message, true);
  }
}

byId("check-all").addEventListener("click", async () => {
  for (const node of nodes.filter(({ kind }) => kind !== "master")) await checkNode(node);
});
byId("retry").addEventListener("click", loadNodes);

/* ---- Hộp thoại gỡ / triển khai lại ---- */

async function askOperation(node, kind) {
  pendingOp = { node, kind };
  const titles = { remove: "Gỡ " + node.hostname + "?", redeploy: "Triển khai lại " + node.hostname + "?",
    forget: "Bỏ " + node.hostname + " khỏi danh bạ?" };
  const texts = {
    remove: "Chạy deploy.sh drain rồi down trên máy, chỉ xoá khỏi danh bạ khi thành công.",
    redeploy: "Đồng bộ code, ghi lại .env.cluster và chạy deploy.sh up.",
    forget: "Chỉ xoá bản ghi, không đụng tới dịch vụ trên máy. Dùng khi máy đã hỏng hoặc chưa triển khai.",
  };
  byId("op-title").textContent = titles[kind];
  byId("op-description").textContent = texts[kind];
  opDialog.querySelector("[name=confirm]").value = "";
  opDialog.querySelector("[name=password]").value = "";
  byId("op-confirm-label").hidden = kind === "redeploy";
  byId("op-password-label").hidden = kind === "forget" || config.ssh_key;
  byId("op-submit").textContent = kind === "redeploy" ? "Triển khai lại" : kind === "remove" ? "Gỡ máy" : "Bỏ khỏi danh bạ";
  byId("op-submit").disabled = false;
  showBlocking("op-blocking", []);
  opDialog.returnValue = "";
  opDialog.showModal();
  if (kind === "remove") {
    try {
      const { blocking } = await request("nodes/" + node.id + "/plan-remove");
      showBlocking("op-blocking", blocking);
      byId("op-submit").disabled = blocking.length > 0;
    } catch (error) {
      showBlocking("op-blocking", [error.message]);
      byId("op-submit").disabled = true;
    }
  }
}

opDialog.addEventListener("close", async () => {
  if (opDialog.returnValue !== "go" || !pendingOp) return;
  const { node, kind } = pendingOp;
  pendingOp = null;
  const confirm = opDialog.querySelector("[name=confirm]").value.trim();
  const password = opDialog.querySelector("[name=password]").value || null;
  opDialog.querySelector("[name=password]").value = "";
  try {
    if (kind === "forget") {
      await request("nodes/" + node.id + "?confirm=" + encodeURIComponent(confirm), "DELETE");
      message("inventory-message", "Đã bỏ " + node.hostname + " khỏi danh bạ.");
    } else {
      const path = "nodes/" + node.id + (kind === "remove" ? "/decommission" : "/redeploy");
      const result = await request(path, "POST", { confirm, password });
      openOperation(result.operation);
    }
  } catch (error) {
    const reasons = error.blocking ? ": " + error.blocking.join("; ") : "";
    message("inventory-message", error.message + reasons, true);
  }
  loadNodes();
});

/* ---- Thao tác và log ---- */

function opRow(op) {
  const item = element("li", "", "op");
  item.dataset.state = op.state;
  const button = element("button", "", "op-button");
  button.type = "button";
  button.append(
    element("strong", opKinds[op.kind] + " · " + op.hostname),
    element("span", opStates[op.state] + " · " + ago(op.created_at), "muted"),
  );
  if (op.error) button.append(element("span", op.error, "op-error"));
  button.addEventListener("click", () => openOperation(op.id));
  item.append(button);
  return item;
}

async function loadOperations() {
  try {
    const ops = await request("operations");
    operations = ops;
    byId("ops").replaceChildren(...ops.map(opRow));
    if (!ops.length) byId("ops").append(element("li", "Chưa có thao tác.", "muted"));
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
    byId("log-meta").textContent = opKinds[op.kind] + " " + op.hostname + " · " + opStates[op.state];
    byId("log").scrollTop = byId("log").scrollHeight;
    if (["queued", "running"].includes(op.state)) {
      setTimeout(pollLog, 1500);
    } else {
      loadOperations();
      loadNodes();
    }
  } catch (error) {
    byId("log-meta").textContent = error.message;
  }
}

/* ---- Khởi động ---- */

async function init() {
  showView();
  step(1);
  try {
    [roles, config] = await Promise.all([request("roles"), request("config")]);
    if (config.ssh_key) {
      byId("ssh-scope").textContent = "Master có khoá SSH; mật khẩu chỉ cần khi khoá chưa được cài trên máy mới.";
    }
    roleInputs();
  } catch {
    message("inventory-message", "Không tải được cấu hình.", true);
  }
  setBusy(false);
  await Promise.all([loadOverview(), loadNodes(), loadOperations()]);
  // tiếp tục theo dõi thao tác đang chạy sau khi tải lại trang
  const running = operations.find((op) => ["queued", "running"].includes(op.state));
  if (running) openOperation(running.id, false);
  setInterval(() => {
    if (document.hidden) return;
    loadOverview();
    loadOperations();
  }, REFRESH_MS);
}

init();
