// What the pages share: reading the API, formatting statistics and tables

async function getJson(url) {
    const response = await fetch(url);
    if (!response.ok) throw new Error(`${url}: ${response.status}`);
    return response.json();
}

const cell = (text, tag = "td") => Object.assign(document.createElement(tag), { textContent: text });

// JSON has no infinity, the API sends it as text
const asNumber = value => value === "inf" ? Infinity : value === "-inf" ? -Infinity : value;

function formatStatistic(value, unit) {
    if (value === null || value === undefined) return "";
    if (value === "inf") return "\u221e";
    if (value === "-inf") return "-\u221e";
    switch (unit) {
        case "money": return value.toLocaleString(undefined, { style: "currency", currency: "USD" });
        case "pct": return `${(value * 100).toFixed(2)}%`;
        case "count": return Math.round(value).toLocaleString();
        case "days": return `${value.toFixed(1)} days`;
        default: return value.toFixed(2);
    }
}

/*
A table sorted by a click on a column's name. columns are [{name, value, text, left}]:
    value(row)  what to sort by, null or undefined if unknown, which goes last either way
    text(row)   what to show, value(row) without it. Negative numbers are red
    draw(row)   an element to show in place of text
    left        true to align the column left, like text
onClick(row) is called for a click on a row. Its first cell is a button, so the keyboard works too.
Returns show(rows). Only the first rows are drawn, with a button for more: a run can have many thousands.
*/
function sortableTable(table, columns, { sortBy, down = true, onClick, title = "", drawn = 300 }) {
    let rows = [], sorted = [], shown = 0, chosen = null;

    function drawHead() {
        const head = document.createElement("tr");
        for (const { name, left } of columns) {
            const button = Object.assign(document.createElement("button"), { type: "button",
                className: "btn btn-link btn-sm p-0", textContent: name + (name === sortBy ? (down ? " \u25bc" : " \u25b2") : "") });
            button.addEventListener("click", () => {
                down = name === sortBy ? !down : true;
                sortBy = name;
                show(rows);
            });
            const th = document.createElement("th");
            if (!left) th.className = "text-right";
            if (name === sortBy) th.setAttribute("aria-sort", down ? "descending" : "ascending");
            th.append(button);
            head.append(th);
        }
        table.tHead.replaceChildren(head);
    }

    function drawRow(row) {
        const tr = document.createElement("tr");
        tr.title = title;
        tr.classList.toggle("table-active", row === chosen);
        columns.forEach(({ value, text, draw, left }, i) => {
            const td = document.createElement("td");
            const content = text ? text(row) : value(row) ?? "";
            if (i === 0) td.append(Object.assign(document.createElement("button"),
                { type: "button", className: "btn btn-link btn-sm p-0", textContent: content }));
            else if (draw) td.append(draw(row));
            else td.textContent = content;
            if (!left) td.className = "text-right" + (value(row) < 0 ? " text-danger" : "");
            tr.append(td);
        });
        tr.addEventListener("click", () => {
            chosen = row;
            for (const other of table.tBodies[0].rows) other.classList.toggle("table-active", other === tr);
            onClick(row);
        });
        return tr;
    }

    function drawMore() {
        const body = table.tBodies[0];
        body.querySelector(".more")?.remove();
        body.append(...sorted.slice(shown, shown + drawn).map(drawRow));
        shown = Math.min(shown + drawn, sorted.length);
        if (shown === sorted.length) return;
        const more = document.createElement("tr");
        more.className = "more";
        const td = Object.assign(document.createElement("td"), { colSpan: columns.length });
        const button = Object.assign(document.createElement("button"), { type: "button", className: "btn btn-link btn-sm p-0",
            textContent: `Show more (${(sorted.length - shown).toLocaleString()} left)` });
        button.addEventListener("click", drawMore);
        td.append(button);
        more.append(td);
        body.append(more);
    }

    function show(newRows) {
        rows = newRows;
        const { value } = columns.find(({ name }) => name === sortBy);
        sorted = [...rows].sort((a, b) => {
            const x = value(a) ?? null, y = value(b) ?? null;
            if (x === null || y === null) return (x === null) - (y === null);
            return (x < y ? -1 : x > y ? 1 : 0) * (down ? -1 : 1);
        });
        shown = 0;
        drawHead();
        table.tBodies[0].replaceChildren();
        drawMore();
    }
    return show;
}

const MAX_COMPARED = 8;   // as many as there are colors to tell apart

// times are YYYY-MM-DD or seconds since 1970
const timeText = time => typeof time === "string" ? time : new Date(time * 1000).toISOString().slice(0, 16).replace("T", " ");

// the chart's crosshair gives daily times as {year, month, day}
const timeKey = time => typeof time === "object"
    ? `${time.year}-${String(time.month).padStart(2, "0")}-${String(time.day).padStart(2, "0")}` : time;

// a run's values that differ from the defaults, as /api/runs gives them
const changedValues = run =>
    Object.entries({ ...run.params, ...run.settings }).map(([name, value]) => `${name}=${value}`).join(", ") || "defaults";

/*
Fills table with the runs of /api/runs. Each has a checkbox to compare it: chosen is a Set of run
ids, which the checkboxes change before onChoose() is called. onClick(run) is for the rest of the row.
*/
function drawRuns(table, runs, { chosen, onChoose, onClick }) {
    const names = (runs.find(run => run.statistics)?.statistics || []).map(statistic => statistic.name);
    const head = document.createElement("tr");
    for (const name of ["Compare", "Created", "Strategy", "Changed values", "State", ...names]) head.append(cell(name, "th"));
    table.tHead.replaceChildren(head);
    table.tBodies[0].replaceChildren(...runs.map(run => {
        const tr = document.createElement("tr");
        tr.dataset.id = run.id;
        const box = Object.assign(document.createElement("input"), { type: "checkbox", checked: chosen.has(run.id), disabled: run.state !== "done" });
        box.setAttribute("aria-label", `Compare the run of ${run.created.replace("T", " ")}`);
        box.addEventListener("change", () => {
            if (box.checked) chosen.add(run.id); else chosen.delete(run.id);
            limitChoice(table, chosen);
            onChoose();
        });
        const first = document.createElement("td");
        first.append(box);
        first.addEventListener("click", event => event.stopPropagation());
        // a button, so the keyboard can open a run too. Its click reaches the row
        const second = document.createElement("td");
        second.append(Object.assign(document.createElement("button"),
            { type: "button", className: "btn btn-link btn-sm p-0", textContent: run.created.replace("T", " ") }));
        const state = cell(run.state);
        if (run.state === "failed") state.className = "text-danger";
        state.title = run.error || "";
        tr.append(first, second, cell(run.strategy || "(not listed)"), cell(changedValues(run)), state);
        for (const name of names) {
            const { value, unit } = run.statistics?.find(statistic => statistic.name === name) || {};
            const td = cell(formatStatistic(value, unit));
            td.className = "text-right" + (asNumber(value) < 0 ? " text-danger" : "");
            tr.append(td);
        }
        tr.addEventListener("click", () => onClick(run));
        return tr;
    }));
    limitChoice(table, chosen);
}

// no more boxes to check once MAX_COMPARED are
function limitChoice(table, chosen) {
    for (const box of table.tBodies[0].querySelectorAll("input:not(:checked)")) {
        box.hidden = chosen.size >= MAX_COMPARED;
    }
}
