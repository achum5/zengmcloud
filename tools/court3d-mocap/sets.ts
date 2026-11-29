// A TOOL, not part of the game: the CMU library's trials that go into the
// court's library of real movement (see pack.test.ts, and the game's
// moves/library.ts), by kind. Picked by watching them: a man dribbling
// (subjects 6, 78), guarding in a stance or sliding (78), up on his feet
// ready to help (77), and running, walking, jogging, cutting,
// backpedalling and standing about (16, 91, 127, 35, 9, 104 and a few
// more); and one jumper.
const pad = (n: number) => String(n).padStart(2, "0");
export const SETS: Record<string, string[]> = {
	dribble: [
		...[
			"02",
			"03",
			"04",
			"05",
			"06",
			"07",
			"08",
			"09",
			"10",
			"11",
			"12",
			"13",
		].map((n) => `06_${n}`),
		...[
			1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 13, 14, 15, 16, 17, 18, 19, 20, 21, 32, 33,
			34, 35,
		].map((n) => `78_${pad(n)}`),
	],
	defend: [24, 25, 26, 27, 28, 29, 30, 12]
		.map((n) => `78_${pad(n)}`)
		.concat(["06_01"]),
	// (Knees bent, up on his feet, arms loose: a help man sagging off.)
	ready: ["77_03"],
	move: [
		...Array.from({ length: 18 }, (_, i) => `127_${pad(i + 3)}`),
		..."08 11 12 13 14 15 16 17 18 19 20 21 22 31 32 33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58"
			.split(" ")
			.map((n) => `16_${n}`),
		..."04 10 17 22 29 31 34 18 57 62 56 58 54"
			.split(" ")
			.map((n) => `91_${n}`),
		"77_02",
		"111_28",
		"113_21",
		"82_08",
		"40_10",
		"06_01",
		"78_12",
		// (Running on at 10-13 ft/s, and running in and pulling up: 35,
		// 9 - not 09_10, its capture jumps - 104, 2, 49.)
		...[17, 18, 19, 20, 21, 22, 23, 24, 25, 26].map((n) => `35_${n}`),
		...[1, 2, 3, 4, 5, 6, 7, 8, 9, 11].map((n) => `09_${pad(n)}`),
		...[53, 54, 55, 56, 57].map((n) => `104_${n}`),
		"02_03",
		"49_04",
	],
	shot: ["124_05"],
};
