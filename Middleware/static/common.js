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
