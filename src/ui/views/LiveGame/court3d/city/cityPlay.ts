import type { CityFilmOf } from "../../../../../common/cityFilm.ts";
import { rgbOf } from "../figure.ts";
import { SLACK_MS, slotOf } from "../pace.ts";
import { logLine } from "../runLog.ts";
import { readCity } from "./cityFile.ts";
import { type CityDetail, cityOnto } from "./cityGl.ts";
import { timeOf } from "./citySky.ts";

// THE CITY THE GAME IS IN, FROM THE AIR: what the lead-in comes on with (see
// leadInFront.ts) - the skyline, the bridge, the river, at the hour the game
// tips there, in the season it is and a night's weather for it. Drawn off its
// own file (cityFile.ts) on a graphics card of its own, all of it let go of
// (`drop`) as the teams' doors shut on it: before anything of the court is
// drawn, and on a phone before the court is on the page at all (see
// Court3D.tsx).

// What a device is given: a phone, a smaller picture at half the rate (the
// game being built beside it), its shadows and ground coarser, nothing
// mirrored in its water.
const PHONE: CityDetail = {
	most: 960,
	samples: 2,
	shadow: 1024,
	pic: 1024,
	mirror: false,
};
const COMPUTER: CityDetail = {
	most: 1600,
	samples: 4,
	shadow: 2048,
	pic: 2048,
	mirror: true,
};
// (Smaller again when frames come this much later than they are asked for,
// over this many - at least so big.)
const LATE = 1.45;
const LATE_OVER = 24;
const MOST_LEAST = 560;

const pictureOf = (part: Uint8Array, size?: number) =>
	createImageBitmap(new Blob([new Uint8Array(part)], { type: "image/webp" }), {
		premultiplyAlpha: "none",
		colorSpaceConversion: "none",
		...(size === undefined
			? {}
			: { resizeWidth: size, resizeHeight: size, resizeQuality: "high" }),
	});

const load = async (
	film: CityFilmOf,
	canvas: HTMLCanvasElement,
	how: CityDetail,
	signal: AbortSignal,
) => {
	const r = await fetch(`/img/cities/${film.key}.bin?v=${film.v}`, { signal });
	if (!r.ok || !r.body) {
		throw new Error(`city ${film.key}: ${r.status}`);
	}
	const city = readCity(
		await new Response(
			r.body.pipeThrough(new DecompressionStream("gzip")),
		).arrayBuffer(),
	);
	const pics = await Promise.all([
		pictureOf(city.part("nearPic"), how.pic),
		pictureOf(city.part("farPic")),
		pictureOf(city.part("farShape")),
	]);
	try {
		if (signal.aborted) {
			return undefined;
		}
		const [near, far, shape] = pics;
		const gl = cityOnto(canvas, city, { near, far, shape }, how);
		return gl ? { gl, head: city.head } : undefined;
	} finally {
		// (On the card: the page's copies let go of.)
		for (const pic of pics) {
			pic.close();
		}
	}
};

export type CityPlay = {
	// The town, as its map has it.
	town: string;
	shots: number;
	// A frame of it, if its turn has come (`stamp`: the screen's - see
	// pace.ts), into a picture so many of the page's pixels across and down.
	draw: (
		stamp: number,
		at: { shot: number; u: number; secs: number },
		fade: number,
		w: number,
		h: number,
	) => void;
	// Its card lost.
	lost: () => boolean;
	drop: () => void;
};

// The film on a canvas, once it is in. (Undefined: no card for it, or let go
// of meanwhile.)
export const cityPlay = async (
	film: CityFilmOf,
	canvas: HTMLCanvasElement,
	{ phone, homeColor }: { phone: boolean; homeColor: string },
	signal: AbortSignal,
): Promise<CityPlay | undefined> => {
	const how = { ...(phone ? PHONE : COMPUTER) };
	const gap = 1000 / (phone ? 30 : 60);
	const began = performance.now();
	const got = await load(film, canvas, how, signal);
	if (!got) {
		return undefined;
	}
	const { gl, head } = got;
	if (signal.aborted) {
		gl.drop();
		return undefined;
	}
	logLine(
		`the city (${film.key}) up in ${((performance.now() - began) / 1000).toFixed(1)} s, ${Math.round(gl.bytes / 1e6)} MB on its card`,
	);
	const look = {
		...timeOf(head, film.key, film.at),
		team: rgbOf(homeColor).map((v) => (v / 255) ** 2.2) as [
			number,
			number,
			number,
		],
	};
	let slot = -Infinity;
	let last: number | undefined;
	const paced = { n: 0, ms: 0, all: 0, frames: 0, worst: 0 };
	return {
		town: head.name,
		shots: gl.shots,
		draw: (stamp, at, fade, w, h) => {
			if (stamp - slot < gap - SLACK_MS) {
				return;
			}
			slot = slotOf(slot, stamp, gap);
			const now = performance.now();
			if (last !== undefined) {
				const dt = now - last;
				paced.n += 1;
				paced.ms += dt;
				paced.all += dt;
				paced.frames += 1;
				paced.worst = Math.max(paced.worst, dt);
				if (paced.n >= LATE_OVER) {
					if (paced.ms / paced.n > gap * LATE && how.most > MOST_LEAST) {
						how.most = Math.max(
							MOST_LEAST,
							Math.round(Math.min(how.most, canvas.width) * 0.75),
						);
					}
					paced.n = 0;
					paced.ms = 0;
				}
			}
			last = now;
			const dpr = Math.min(2, window.devicePixelRatio || 1);
			gl.draw(at, Math.round(w * dpr), Math.round(h * dpr), { ...look, fade });
		},
		lost: gl.lost,
		drop: () => {
			if (paced.frames > 0) {
				logLine(
					`the city: ${paced.frames} frames, ${(paced.all / paced.frames).toFixed(0)} ms apart, the longest ${paced.worst.toFixed(0)}, ${canvas.width} px across`,
				);
			}
			gl.drop();
		},
	};
};
