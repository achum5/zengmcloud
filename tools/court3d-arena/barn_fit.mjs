// Run with Node 24 and the BARN_DECK_CHECK export, not the live file.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { parseBowl } from "../../src/ui/views/LiveGame/court3d/bowlData.ts";
import {
	BENCH_SEATS, TABLE_D, TABLE_H, TABLE_Y, seatSpot, standSpot,
} from "../../src/ui/views/LiveGame/court3d/geometry.ts";

const b = parseBowl(Uint8Array.from(readFileSync(process.argv[2])).buffer);
const floor = [];
for (let i = 0; i < b.index.length; i += 3) {
	const tri = Array.from(b.index.slice(i, i + 3), k =>
		Array.from(b.pos.slice(3*k, 3*k+3), n => n*b.unit),
	);
	if (tri.every(p => p[2] === -2)) {
		floor.push(tri);
	}
}
assert.ok(floor.length, "Expected the lowered perimeter in the baked bowl");
const edge = (a, b, x, y) => (b[0]-a[0])*(y-a[1]) - (b[1]-a[1])*(x-a[0]);
const below = ({x, y}) => floor.some(([a,b,c]) => {
	const sides = [edge(a,b,x,y), edge(b,c,x,y), edge(c,a,x,y)];
	return sides.every(n => n >= 0) || sides.every(n => n <= 0);
});
const seats = [0, 1].flatMap(t =>
	Array.from({length: BENCH_SEATS}, (_, i) => seatSpot(t, i)),
);
// Only include the far sideline triangles crossing midcourt. The end
// returns also have negative y coordinates, but do not border the table.
const far = floor.filter(tri =>
	tri.every(p => p[1] < 0) && tri.some(p => p[0] < 47) && tri.some(p => p[0] > 47),
);
assert.ok(far.length);
const lip = Math.max(...far.flat().map(p => p[1]));
console.log({
	lip, seatsBelow: seats.filter(below).length,
	standingBelow: seats.map(standSpot).filter(below).length,
	tableFront: TABLE_Y, tableBack: TABLE_Y-TABLE_D,
	minimumTableShift: Math.max(0, TABLE_Y-lip),
	tableHeightAboveWoodIfLowered: TABLE_H-2,
});
assert.equal(seats.filter(below).length, seats.length, "Seat center on wood");
assert.ok(!below({x: 47, y: 25}), "Lower floor extends through midcourt");
