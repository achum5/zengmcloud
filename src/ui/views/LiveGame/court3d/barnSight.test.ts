import { expect, test } from "vitest";
import { parseBowl } from "./bowlData.ts";
import { houseSections, houseSeats, seatIn, seatsNear } from "./seatMap.ts";
import { seatStand } from "./cameraView.ts";
import { sitsUp } from "./sightLine.ts";

// Test a midpoint in every row and every seat beside the two corner posts.
// BARN_ALL_SEATS=1 repeats the geometry check across the entire raised bowl.
test("Barn cameras retain a sightline in the selected row", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const bowl = parseBowl(
		Uint8Array.from(fs.readFileSync("public/img/arena/bowl-barn-deck.bin"))
			.buffer,
	);
	const house = houseSeats(bowl);
	const banks = houseSections(bowl, undefined, undefined, "barn").slice(-44);
	const lift = (i: number) =>
		sitsUp(bowl, (h) => seatStand(house, i, 1, h).seat!.seat.eye);
	const obstructed: string[] = [];
	for (const bank of banks) {
		for (const row of bank.rows) {
			const label = bank.name + "/" + row.name;
			const all =
				process.env.BARN_ALL_SEATS === "1" ||
				label === "203/12" ||
				label === "223/12";
			for (const i of all
				? row.seats
				: [seatIn(row, Math.floor(row.count / 2))]) {
				if (lift(i) !== undefined) continue;
				obstructed.push(label);
				const { seat, unit } = house;
				const near = seatsNear(house, [
					seat[4 * i]! * unit,
					seat[4 * i + 1]! * unit,
					seat[4 * i + 2]! * unit,
				]);
				const fallback = near.find((j) => lift(j) !== undefined);
				expect(row.seats, label).toContain(fallback);
			}
		}
	}
	expect(obstructed).toEqual(["203/12", "223/12"]);
}, 60000);
