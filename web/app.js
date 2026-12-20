"use strict";

const byId = (id) => document.getElementById(id);
const integerFormat = new Intl.NumberFormat("en-IE");
const dateFormat = new Intl.DateTimeFormat("en-GB", {
  timeZone: "UTC", dateStyle: "medium", timeStyle: "short",
});
const typeNames = {
  DEPOSIT: "Deposit", BONUS_AWARD: "Bonus award", STAKE: "Stake", WIN: "Win",
  CANCEL: "Stake returned", BONUS_CONVERT: "Bonus conversion", BONUS_FORFEIT: "Bonus forfeiture",
};

let demo = false;
let snapshot;
let cursorStack = [null];
let nextCursor;
let busy = false;
let revision = 0;

function money(cents) {
  const value = BigInt(cents);
  const magnitude = value < 0n ? -value : value;
  const fraction = String(magnitude % 100n).padStart(2, "0");
  return `${value < 0n ? "−" : ""}€${integerFormat.format(magnitude / 100n)}.${fraction}`;
}

function parseAmount(value, allowZero = false) {
  const match = /^(\d{1,7})(?:[.,](\d{1,2}))?$/.exec(value.trim());
  if (!match) throw new Error("Enter an amount with up to two decimal places.");
  const cents = BigInt(match[1]) * 100n + BigInt((match[2] || "").padEnd(2, "0"));
  if (cents < (allowZero ? 0n : 1n) || cents > 100_000_000n) {
    throw new Error("Amount is outside the permitted range.");
  }
  return cents;
}

function encodeRequest(data) {
  // All request bodies are flat objects. Emit BigInt amounts as JSON integer literals.
  const entries = Object.entries(data).map(([key, value]) => {
    const encoded = typeof value === "bigint" ? value.toString() : JSON.stringify(value);
    return JSON.stringify(key) + ":" + encoded;
  });
  return "{" + entries.join(",") + "}";
}

async function request(path, data, headers = {}, timeout = 12000) {
  const options = data === undefined ? {} : {
    method: "POST",
    headers: {"Content-Type": "application/json", ...headers},
    body: encodeRequest(data),
  };
  const response = await fetch(path, {...options, signal: AbortSignal.timeout(timeout)});
  const result = await response.json();
  if (!response.ok) throw new Error(result.error || "Request failed.");
  return result;
}

function feedback(message, error = false) {
  const status = byId("feedback");
  status.textContent = message;
  status.classList.toggle("error", error);
}

function updateOptions(select, items, label, emptyLabel) {
  const previous = select.value;
  select.replaceChildren(new Option(items.length ? "Choose an item" : emptyLabel, ""));
  for (const item of items) select.add(new Option(label(item), item.id));
  if (items.some((item) => item.id === previous)) select.value = previous;
  else if (items.length) select.value = items[0].id;
  select.disabled = items.length === 0;
  for (const button of select.form.querySelectorAll("button")) button.disabled = select.disabled;
}

function renderWallet(data) {
  snapshot = data;
  byId("real-balance").textContent = money(data.real);
  byId("bonus-balance").textContent = money(data.bonusBalance);
  byId("ggr").textContent = money(data.ggr);
  byId("report-day").textContent = `${data.utcDay} UTC · Updates after event processing`;
  const bonus = data.bonus;
  byId("bonus-status").textContent = bonus ? {
    ACTIVE: "Active", COMPLETED: "Completed", EXPIRED: "Expired",
  }[bonus.status] : "Available";
  byId("bonus-detail").textContent = !bonus
    ? "Get a 100% match on your first qualifying deposit of €20 or more, up to €100."
    : {
      ACTIVE: `Expires ${dateFormat.format(new Date(bonus.expires_at))} UTC · €5.00 maximum stake`,
      COMPLETED: "Wagering complete. The remaining bonus moved to the real balance.",
      EXPIRED: "The wagering window ended and the remaining bonus was forfeited.",
    }[bonus.status];
  byId("progress-group").hidden = !bonus;
  if (bonus) {
    const percent = 100n * BigInt(bonus.wagered) / BigInt(bonus.required);
    byId("wager-progress").value = Number(percent);
    byId("percent").textContent = `${percent}%`;
    byId("wagered").textContent = `${money(bonus.wagered)} of ${money(bonus.required)} wagered`;
  }
  updateOptions(byId("pending-deposit"), data.pendingDeposits,
    (deposit) => `${money(deposit.amount)} · ${deposit.id.slice(0, 8)}`, "No pending deposits");
  updateOptions(byId("open-round"), data.openRounds,
    (round) => `${money(BigInt(round.real_stake) + BigInt(round.bonus_stake))} · ${round.id.slice(0, 8)}`, "No open rounds");
}

function renderHistory(data) {
  const body = byId("history-body");
  body.replaceChildren();
  for (const item of data.items) {
    const row = body.insertRow();
    const values = [
      typeNames[item.type] || item.type, item.bucket === "real" ? "Real" : "Bonus",
      (BigInt(item.amount) > 0n ? "+" : "") + money(item.amount), money(item.balance_after),
      item.reference.slice(0, 8), dateFormat.format(new Date(item.timestamp)),
    ];
    values.forEach((value) => { row.insertCell().textContent = value; });
    row.cells[2].className = BigInt(item.amount) > 0n ? "positive" : "negative";
    row.cells[4].title = item.reference;
  }
  if (!data.items.length) {
    const cell = body.insertRow().insertCell();
    cell.colSpan = 6;
    cell.textContent = "No transactions on this page.";
  }
  nextCursor = data.nextCursor;
  byId("page-number").textContent = `Page ${cursorStack.length}`;
  byId("newer").disabled = cursorStack.length === 1;
  byId("older").disabled = !nextCursor;
}

async function loadHistory(stack = cursorStack) {
  const before = stack.at(-1);
  const data = await request(`/transactions?limit=8${before ? `&before=${encodeURIComponent(before)}` : ""}`);
  cursorStack = stack;
  renderHistory(data);
}

async function refresh(freshHistory = false) {
  await Promise.all([
    request("/wallet").then(renderWallet),
    loadHistory(freshHistory ? [null] : cursorStack),
  ]);
}

function pendingKey(scope, amount) {
  const pending = JSON.parse(sessionStorage.getItem(scope) || "null");
  if (pending?.amount === amount.toString()) return pending.key;
  const key = crypto.randomUUID();
  sessionStorage.setItem(scope, JSON.stringify({amount: amount.toString(), key}));
  return key;
}

async function run(action, success) {
  if (busy) return;
  busy = true;
  revision++;
  feedback("");
  try {
    await action();
    if (success) feedback(success);
  } catch (error) {
    feedback(error.message || "Request failed.", true);
  } finally {
    busy = false;
  }
}

function handleForm(id, handler) {
  byId(id).addEventListener("submit", (event) => {
    event.preventDefault();
    run(() => handler(event.submitter));
  });
}

handleForm("deposit-form", async () => {
  const amountCents = parseAmount(byId("deposit-amount").value);
  const key = pendingKey("wallet-deposit", amountCents);
  await request("/deposits", {amountCents}, {"Idempotency-Key": key});
  sessionStorage.removeItem("wallet-deposit");
  await refresh(true);
  feedback("Deposit created. Awaiting provider confirmation.");
});

handleForm("simulate-form", async () => {
  const deposit = snapshot?.pendingDeposits.find((item) => item.id === byId("pending-deposit").value);
  if (!deposit) throw new Error("Select a pending deposit.");
  await request("/demo/psp", {depositId: deposit.id, amountCents: BigInt(deposit.amount)});
  await refresh(true);
  feedback("Deposit confirmed.");
});

handleForm("play-form", async () => {
  const stakeCents = parseAmount(byId("stake-amount").value);
  const roundId = pendingKey("wallet-round", stakeCents);
  await request("/rounds", {roundId, stakeCents});
  sessionStorage.removeItem("wallet-round");
  await refresh(true);
  feedback("Round opened.");
});

handleForm("finalize-form", async (submitter) => {
  const roundId = byId("open-round").value;
  if (!roundId) throw new Error("Select an open round.");
  const action = submitter?.value || "settle";
  const data = action === "settle" ? {winCents: parseAmount(byId("win-amount").value, true)} : {};
  await request(`/demo/rounds/${roundId}/${action}`, data);
  await refresh(true);
  feedback(action === "settle" ? "Round settled." : "Round cancelled.");
});

byId("refresh").addEventListener("click", () => run(() => refresh()));
byId("newer").addEventListener("click", () => run(() => loadHistory(cursorStack.slice(0, -1))));
byId("older").addEventListener("click", () => run(() => loadHistory([...cursorStack, nextCursor])));

run(async () => {
  ({demo} = await request("/session", {}));
  await refresh();
  for (const id of ["environment", "simulate-form", "finalize-form"]) byId(id).hidden = !demo;
  setInterval(async () => {
    if (busy || document.hidden) return;
    const currentRevision = revision;
    try {
      const data = await request("/wallet", undefined, {}, 4000);
      if (revision === currentRevision) renderWallet(data);
    } catch (error) {
      if (revision === currentRevision) feedback(error.message || "Could not refresh wallet.", true);
    }
  }, 5000);
});
