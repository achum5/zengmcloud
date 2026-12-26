import { FACINGS, type FilmPath, PAD } from "./choose.ts";
import { FILM_HZ } from "./library.ts";
import { setFilm } from "./load.ts";

// (For tests: the film as the game has it, from the repository's own file.)
const importNode = (name: string) => import(/* @vite-ignore */ name);
export const filmBytes = async (): Promise<Uint8Array> => {
	const [{ readFileSync }, { gunzipSync }] = await Promise.all([
		importNode("node:fs"),
		importNode("node:zlib"),
	]);
	return gunzipSync(readFileSync("public/img/moves/joints.bin"));
};
export const filmForTests = async (): Promise<void> => {
	setFilm(await filmBytes());
};

// A way over the floor, told a frame at a time (typical feet, his left the
// left): off to a run, round to his left, and up to a stop.
export const wayOf = (n: number, side: 1 | -1): FilmPath => {
	const m = n + 2 * PAD;
	const none = () => new Float64Array(m);
	const p: FilmPath = {
		n,
		x: none(),
		y: none(),
		yaw: none(),
		hoopF: none(),
		hoopS: none(),
		low: none(),
		lowBy: none(),
		ball: new Uint8Array(m),
		beat: none(),
		goal: none(),
		line: none(),
		told: none().fill(1),
		lean: new Uint8Array(m * FACINGS).fill(90),
	};
	let [x, y, yaw] = [0, 0, 0];
	for (let i = 0; i < m; i++) {
		const u = (i - PAD) / n;
		const pace = 14 * Math.max(0, Math.min(1, 6 * u, 5 * (1 - u)));
		yaw += (side * (u > 0.4 && u < 0.7 ? 1.4 : 0)) / FILM_HZ;
		x += (pace * Math.cos(yaw)) / FILM_HZ;
		y += (pace * Math.sin(yaw)) / FILM_HZ;
		p.x[i] = x;
		p.y[i] = y;
		p.yaw[i] = yaw;
	}
	return p;
};
