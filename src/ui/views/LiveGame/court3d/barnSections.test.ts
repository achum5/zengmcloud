import { expect, test } from "vitest";
import { parseBowl } from "./bowlData.ts";
import { houseSections, seatIn } from "./seatMap.ts";

test("both Barn bakes expose all 44 ticket sections and every modeled seat once", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	for (const suffix of ["", "-deck"]) {
		const bowl = parseBowl(
			Uint8Array.from(
				fs.readFileSync(`public/img/arena/bowl-barn${suffix}.bin`),
			).buffer,
		);
		const banks = houseSections(bowl, undefined, undefined, "barn").slice(-44);
		const seats = banks.flatMap((b) =>
			b.rows.flatMap((r) =>
				Array.from({ length: r.count }, (_, i) => seatIn(r, i)),
			),
		);
		expect(seats.length).toBe(bowl.seats);
		expect(new Set(seats).size).toBe(bowl.seats);
		const ranges = [
			[101, 1, 30],
			[102, 1, 29],
			[103, 8, 29],
			[104, 2, 28],
			[108, 2, 30],
			[109, 24, 34],
			[110, 1, 32],
			[113, 23, 34],
			[114, 2, 29],
			[115, 2, 28],
			[119, 8, 29],
			[120, 2, 29],
			[201, 1, 16],
			[203, 4, 15],
			[204, 1, 13],
			[205, 1, 12],
			[211, 1, 15],
			[216, 1, 12],
			[223, 4, 15],
			[224, 1, 16],
		] as const;
		for (const [i, bank] of banks.entries()) {
			const number = i < 20 ? 101 + i : 201 + i - 20;
			expect(bank.name).toBe(String(number));
			const [, first, last] = ranges.findLast(([start]) => start <= number)!;
			expect(bank.rows.map((r) => r.name)).toEqual(
				Array.from({ length: last - first + 1 }, (_, j) => String(first + j)),
			);
		}
	}
});
