// Marks one trade on a candle chart: shaded from entry to exit, a line and a label at each, and
// a dotted line from the entry price to the exit price
const ENTRY_COLOR = "#1565c0", EXIT_COLOR = "#6a1b9a";

/*
Returns {show(trade), marks()}. show(null) removes the marks. trade is {entry, exit, color}:
    entry, exit  {time, price, lines}, lines being the label's two rows of text. time must be a bar's
    color        of the shading
marks() gives where they were last drawn, in pixels, or null.
*/
function tradeHighlight(chart, series) {
    let trade = null, marks = null, requestUpdate = () => {};

    // asked for on every draw, so the marks follow zooming, new prices and bars that move
    function place() {
        marks = null;
        if (!trade) return;
        const point = ({ time, price, lines }) =>
            ({ x: chart.timeScale().timeToCoordinate(time), y: series.priceToCoordinate(price), lines });
        const entry = point(trade.entry), exit = point(trade.exit);
        if ([entry.x, entry.y, exit.x, exit.y].includes(null)) return;
        marks = { entry, exit, color: trade.color };
    }

    const shading = {
        zOrder: () => "bottom",
        renderer: () => ({
            draw: target => target.useMediaCoordinateSpace(({ context, mediaSize }) => {
                if (!marks) return;
                context.fillStyle = marks.color + "26";
                context.fillRect(marks.entry.x, 0, Math.max(marks.exit.x - marks.entry.x, 1), mediaSize.height);
            }),
        }),
    };

    const ROW = 15, PAD = 6, GAP = 4;

    // the label of one end, on the outside of the trade so the two don't cover each other
    function labelBox(context, { x, lines }, side, width) {
        const w = Math.max(...lines.map(line => context.measureText(line).width)) + 2 * PAD;
        const left = side === "left" ? x - GAP - w : x + GAP;
        return { left: Math.max(0, Math.min(left, width - w)), top: GAP, w, h: lines.length * ROW + PAD };
    }

    const lines = {
        zOrder: () => "top",
        renderer: () => ({
            draw: target => target.useMediaCoordinateSpace(({ context, mediaSize }) => {
                if (!marks) return;
                const { entry, exit } = marks;
                context.font = "bold 12px -apple-system, 'Segoe UI', Roboto, sans-serif";
                context.textBaseline = "middle";
                context.textAlign = "left";
                context.lineWidth = 2;

                context.strokeStyle = "#37474f";
                context.setLineDash([2, 3]);
                context.beginPath();
                context.moveTo(entry.x, entry.y);
                context.lineTo(exit.x, exit.y);
                context.stroke();

                const boxes = [];
                for (const [end, color, side] of [[entry, ENTRY_COLOR, "left"], [exit, EXIT_COLOR, "right"]]) {
                    if (end.x < 0 || end.x > mediaSize.width) continue;
                    context.strokeStyle = context.fillStyle = color;
                    context.setLineDash([6, 4]);
                    context.beginPath();
                    context.moveTo(end.x, 0);
                    context.lineTo(end.x, mediaSize.height);
                    context.stroke();

                    context.setLineDash([]);
                    context.beginPath();
                    context.arc(end.x, end.y, 5, 0, 2 * Math.PI);
                    context.fill();
                    context.strokeStyle = "#fff";
                    context.stroke();

                    const box = labelBox(context, end, side, mediaSize.width);
                    // pushed together by the edge of the chart
                    const other = boxes[0];
                    if (other && box.left < other.left + other.w && other.left < box.left + box.w) box.top += other.h + GAP;
                    boxes.push(box);
                    context.fillStyle = color;
                    context.fillRect(box.left, box.top, box.w, box.h);
                    context.fillStyle = "#fff";
                    end.lines.forEach((line, i) =>
                        context.fillText(line, box.left + PAD, box.top + PAD / 2 + ROW * (i + 0.5)));
                }
            }),
        }),
    };

    series.attachPrimitive({
        attached: param => { requestUpdate = param.requestUpdate; },
        updateAllViews: place,
        paneViews: () => [shading, lines],
    });
    return {
        show(newTrade) {
            trade = newTrade;
            requestUpdate();
        },
        marks: () => marks,
    };
}
