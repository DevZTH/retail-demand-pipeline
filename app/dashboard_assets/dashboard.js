"use strict";

const byId = (id) => document.getElementById(id);
const dags = {
    retail_pipeline: "Расчёт рекомендаций",
    infra_check: "Проверка инфраструктуры",
};
const badges = {
    complete: ["Подтверждены", "good"],
    incomplete: ["Неполные", "warn"],
    unconfirmed: ["Не подтверждены", "warn"],
    queued: ["В очереди", ""],
    running: ["Выполняется", "running"],
    success: ["Завершён", "good"],
    failed: ["Сбой", "error"],
    canceled: ["Отменён", "warn"],
};
const number = new Intl.NumberFormat("ru");
const timestamp = new Intl.DateTimeFormat("ru", { dateStyle: "short", timeStyle: "short" });
const calendar = new Intl.DateTimeFormat("ru", { dateStyle: "medium", timeZone: "UTC" });
const controls = document.querySelectorAll("button[data-dag]");
const login = byId("login");
const actionMessage = byId("action-message");
let token;
let chosenDate = "";
let overviewRequest;
let runsRequest;
let launching = false;

async function api(path, { body, accessToken, signal } = {}) {
    const headers = { Accept: "application/json" };
    if (body !== undefined) headers["Content-Type"] = "application/json";
    if (accessToken) headers.Authorization = "Bearer " + accessToken;
    const response = await fetch(path, {
        method: body === undefined ? "GET" : "POST",
        headers,
        body: body === undefined ? undefined : JSON.stringify(body),
        cache: "no-store",
        signal,
    });
    if (!response.ok) {
        const result = await response.json().catch(() => ({}));
        const message = typeof result.detail === "string" ? result.detail : "Не удалось выполнить запрос.";
        throw Object.assign(new Error(message), { status: response.status });
    }
    return response.json();
}

function cell(row, content) {
    const node = row.insertCell();
    if (content instanceof Node) node.append(content);
    else node.textContent = content;
    return node;
}

function badge(status) {
    const [label, style] = badges[status] ?? [status ?? "—", ""];
    const node = document.createElement("span");
    node.className = "badge " + style;
    node.textContent = label;
    return node;
}

function tableState(table, message, text) {
    byId(table).hidden = Boolean(text);
    byId(message).textContent = text;
    byId(message).hidden = !text;
}

function renderOverview(snapshot, message) {
    const rows = snapshot?.stores ?? [];
    const day = snapshot?.business_date;
    const published = snapshot?.published_at;
    const expected = rows.filter((store) => store.expected_positions > 0);
    const withPublication = expected.filter((store) => store.published_positions > 0);
    const incomplete = expected.filter((store) => store.input_status !== "complete");
    const ready = expected.reduce((sum, store) => sum + store.actionable_positions, 0);
    const positions = expected.reduce((sum, store) => sum + store.expected_positions, 0);

    byId("overview-note").textContent = message ?? "Данные обновлены в " + timestamp.format(new Date());
    byId("business-date").value = chosenDate || day || "";
    byId("published-at").textContent = published ? timestamp.format(new Date(published)) : "—";
    byId("publication-note").textContent = published ? "Местное время" : "Нет активной версии за выбранную дату";
    byId("published-stores").textContent = expected.length ? withPublication.length + " / " + expected.length : "—";
    byId("ready-positions").textContent = positions ? number.format(ready) + " / " + number.format(positions) : "—";
    byId("incomplete-stores").textContent = expected.length ? number.format(incomplete.length) : "—";

    const previousDay = day && new Date(day + "T00:00:00Z");
    if (previousDay) previousDay.setUTCDate(previousDay.getUTCDate() - 1);
    byId("sales-date").textContent = previousDay
        ? "Полнота продаж за " + calendar.format(previousDay)
        : "Полнота продаж за день перед расчётом";
    const hasExport = Boolean(day && rows.some((store) => store.published_positions > 0));
    byId("export-link").hidden = !hasExport;
    if (hasExport) {
        byId("export-link").href = "/export/csv?date=" + encodeURIComponent(day);
        byId("export-link").download = "recommendations-" + day + ".csv";
    }

    const table = byId("stores-body");
    table.replaceChildren();
    if (day) {
        for (const store of rows) {
            const row = table.insertRow();
            cell(row, "№ " + store.store_id);
            cell(row, badge(store.input_status));
            cell(row, [store.unique_events, store.expected_events].map(
                (count) => count == null ? "—" : number.format(count)
            ).join(" / "));
            cell(row, number.format(store.published_positions) + " / " + number.format(store.expected_positions));
            cell(row, number.format(store.actionable_positions));
        }
    }
    tableState("stores-table", "stores-message", table.rows.length ? "" : "За выбранную дату пока нет данных.");
}

async function refreshOverview() {
    overviewRequest?.abort();
    const request = new AbortController();
    overviewRequest = request;
    try {
        const query = chosenDate ? "?business_date=" + encodeURIComponent(chosenDate) : "";
        const snapshot = await api("/ops/overview" + query, { signal: request.signal });
        const message = !snapshot.initialized ? "Схема появится при первом запуске расчёта." : undefined;
        renderOverview(snapshot, message);
    } catch (error) {
        if (error.name !== "AbortError") renderOverview(null, error.message);
    }
}

function notify(message, failed = false) {
    actionMessage.hidden = !message;
    actionMessage.textContent = message;
    actionMessage.toggleAttribute("data-error", failed);
}

function endSession(message = "") {
    token = undefined;
    runsRequest?.abort();
    byId("controls").hidden = true;
    byId("polling-label").hidden = true;
    login.hidden = false;
    tableState("runs-table", "runs-message", "Войдите в Airflow, чтобы увидеть историю запусков.");
    notify(message, Boolean(message));
}

async function refreshRuns() {
    if (!token) return;
    runsRequest?.abort();
    const request = new AbortController();
    runsRequest = request;
    const results = await Promise.allSettled(Object.keys(dags).map(
        (dag) => api("/ops/airflow/" + dag + "/runs", { accessToken: token, signal: request.signal })
    ));
    if (request.signal.aborted) return;
    const errors = results.filter((result) => result.status === "rejected").map((result) => result.reason);
    if (errors.some((error) => error.status === 401)) {
        endSession("Сессия Airflow завершилась. Войдите снова.");
        return;
    }
    const runs = results.flatMap((result) => result.status === "fulfilled" ? result.value : []);
    runs.sort((left, right) => new Date(right.run_after) - new Date(left.run_after));
    const table = byId("runs-body");
    table.replaceChildren();
    for (const run of runs.slice(0, 8)) {
        const row = table.insertRow();
        const label = cell(row, dags[run.dag_id]);
        const id = document.createElement("small");
        id.textContent = run.dag_run_id;
        label.append(id);
        const time = run.start_date ?? run.run_after;
        cell(row, time ? timestamp.format(new Date(time)) : "—");
        cell(row, badge(run.state));
    }
    const warning = errors[0]?.message || "";
    tableState("runs-table", "runs-message", runs.length ? "" : warning || "Запусков пока нет.");
    if (runs.length && warning) {
        byId("runs-message").textContent = warning;
        byId("runs-message").hidden = false;
    }
}

async function refresh() {
    await Promise.all([refreshOverview(), refreshRuns()]);
}

login.addEventListener("submit", async (event) => {
    event.preventDefault();
    const sender = login.querySelector("button");
    sender.disabled = true;
    const fields = new FormData(login);
    notify("");
    try {
        const username = fields.get("username");
        const { access_token } = await api("/ops/airflow/session", {
            body: { username, password: fields.get("password") },
        });
        token = access_token;
        byId("session-user").textContent = username;
        login.hidden = true;
        byId("controls").hidden = false;
        byId("polling-label").hidden = false;
        await refreshRuns();
    } catch (error) {
        notify(error.message, true);
    } finally {
        sender.disabled = false;
        login.elements.password.value = "";
    }
});

for (const button of controls) {
    button.addEventListener("click", async () => {
        if (launching || !token) return;
        launching = true;
        for (const control of controls) control.disabled = true;
        notify("Передаём запуск в Airflow…");
        try {
            await api("/ops/airflow/" + button.dataset.dag + "/runs", { body: {}, accessToken: token });
            if (token) notify("Airflow поставил в очередь задачу «" + dags[button.dataset.dag] + "».");
            await refreshRuns();
        } catch (error) {
            if (error.status === 401) endSession("Сессия Airflow завершилась. Войдите снова.");
            else if (token) notify(error.message, true);
        } finally {
            launching = false;
            for (const control of controls) control.disabled = false;
        }
    });
}

byId("logout").addEventListener("click", () => endSession());
byId("refresh").addEventListener("click", refresh);
byId("business-date").addEventListener("change", (event) => {
    chosenDate = event.target.value;
    refreshOverview();
});
const tabs = Array.from(document.querySelectorAll('[role="tab"]'));

function selectTab(selected) {
    for (const tab of tabs) {
        const active = tab === selected;
        tab.setAttribute("aria-selected", String(active));
        tab.tabIndex = active ? 0 : -1;
        const panel = byId(tab.getAttribute("aria-controls"));
        panel.hidden = !active;
        const frame = panel.querySelector("iframe[data-src]");
        if (active && frame) {
            frame.src = frame.dataset.src;
            delete frame.dataset.src;
        }
    }
}

tabs.forEach((tab, index) => {
    tab.addEventListener("click", () => selectTab(tab));
    tab.addEventListener("keydown", (event) => {
        const positions = {
            ArrowLeft: (index + tabs.length - 1) % tabs.length,
            ArrowRight: (index + 1) % tabs.length,
            Home: 0,
            End: tabs.length - 1,
        };
        if (!Object.hasOwn(positions, event.key)) return;
        event.preventDefault();
        const next = tabs[positions[event.key]];
        selectTab(next);
        next.focus();
    });
});

for (const link of document.querySelectorAll('.sidebar a[href^="#"]')) {
    link.addEventListener("click", () => selectTab(tabs[0]));
}

function updateNav() {
    for (const link of document.querySelectorAll(".sidebar nav a")) {
        if (link.hash === (window.location.hash || "#overview")) link.setAttribute("aria-current", "location");
        else link.removeAttribute("aria-current");
    }
}
window.addEventListener("hashchange", updateNav);
updateNav();
refresh();
setInterval(() => { if (!document.hidden) refresh(); }, 15000);
