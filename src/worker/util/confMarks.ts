import { idb } from "../db/index.ts";
import g from "./g.ts";
import type {
	CourtConfSlot,
	CourtDecalPlaced,
	CourtStyle,
	CourtTeamSlot,
	GameSite,
} from "../../common/types.ts";
import type { CollegeConf } from "../../common/collegeTypes.ts";
import { COLLEGE_CONFERENCES } from "../../common/collegeSchools.ts";
import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import { getTeamInfoBySeason } from "./getTeamInfoBySeason.ts";

// A SCHOOL'S CONFERENCE ON ITS FLOOR (see CourtConfSlot): a real floor is
// painted with its conference's marks - a logo in each lane, say - and a
// School Info file's floor comes without them, with where they go: painted
// back in for each game, as the conference the school is in that season.
// Still the one the floor was painted for, the mark as the real floor has
// it; moved (realignment, Manage Confs, Manage Schools), the new one's logo
// in the floor's colors; in none, or one with no logo, the bare floor.

// The conference's key in a School Info file: the file's own for one it
// added, the built-in one's for a built-in one (keyed by cid, as
// schoolInfo.ts reads them).
export const confKeyOf = (conf: CollegeConf): string | undefined =>
	conf.key ?? COLLEGE_CONFERENCES[conf.cid]?.key;

const schoolConf = async (
	tid: number,
	season: number,
): Promise<CollegeConf | undefined> => {
	let cid: number | undefined;
	try {
		cid = (await idb.merged.teamSeasons.getByTidSeason(tid, season))?.cid;
		if (cid === undefined) {
			cid = (await idb.cache.schools.get(sidOfTid(tid)))?.cid;
		}
	} catch {
		return undefined;
	}
	if (cid === undefined) {
		return undefined;
	}
	const conf = (g.get("collegeConfs") ?? []).find((c) => c.cid === cid);
	return conf && !conf.retired ? conf : undefined;
};

// What goes in one place, for a school in `conf`: the mark as painted, the
// conference's logo painted to fit, or nothing.
export type SlotFill =
	| { kind: "mark"; href: string }
	| { kind: "logo"; src: string }
	| undefined;
export const slotFill = (
	slot: CourtConfSlot,
	conf: { key?: string; imgURL?: string } | undefined,
): SlotFill => {
	if (!conf) {
		return undefined;
	}
	if (
		slot.mark &&
		conf.key === slot.conf &&
		(slot.logo === undefined || (conf.imgURL ?? "") === slot.logo)
	) {
		return { kind: "mark", href: slot.mark };
	}
	return conf.imgURL ? { kind: "logo", src: conf.imgURL } : undefined;
};

// THE MARKS FOR A GAME on the home school's floor: decals, each in its own
// place (CourtDecalPlaced.at).
export const confDecals = async (
	court: CourtStyle | undefined,
	game: { season: number; teams: { tid: number }[] },
): Promise<CourtDecalPlaced[]> => {
	const tid = game.teams[0]?.tid;
	if (!court?.confSlots?.length || tid === undefined || !isSchoolTid(tid)) {
		return [];
	}
	return confMarksOn(court, await schoolConf(tid, game.season));
};

// The marks of a conference on a school's floor.
export const confMarksOn = async (
	court: CourtStyle,
	conf: CollegeConf | undefined,
): Promise<CourtDecalPlaced[]> => {
	const slots = court.confSlots ?? [];
	const info = conf ? { key: confKeyOf(conf), imgURL: conf.imgURL } : undefined;
	const out: CourtDecalPlaced[] = [];
	for (const slot of slots) {
		const fill = slotFill(slot, info);
		const rot = slot.rot ?? 0;
		if (fill?.kind === "mark") {
			out.push({
				href: fill.href,
				at: {
					x: slot.x,
					y: slot.y,
					w: slot.markW ?? slot.w,
					h: slot.markH ?? slot.h,
					rot,
				},
			});
		} else if (fill?.kind === "logo") {
			const painted = await paintedLogo(fill.src, slot);
			out.push({
				href: painted?.href ?? fill.src,
				at: {
					x: slot.x,
					y: slot.y,
					w: painted?.w ?? slot.w,
					h: painted?.h ?? slot.h,
					rot,
				},
			});
		}
	}
	return out;
};

// THE TWO TEAMS' LOGOS ON A NEUTRAL FLOOR (see CourtTeamSlot), for a game
// (its box score's order, home side first): each slot's team, by the bench
// it is in front of - the home side's on the right, as the game seats them.
export const benchTid = (
	slot: Pick<CourtTeamSlot, "bench">,
	teams: { tid: number }[],
): number | undefined => teams[slot.bench === "right" ? 0 : 1]?.tid;

export const siteTeamDecals = async (
	site: GameSite | undefined,
	game: { season: number; teams: { tid: number }[] },
): Promise<CourtDecalPlaced[]> => {
	const out: CourtDecalPlaced[] = [];
	for (const slot of site?.court?.teamSlots ?? []) {
		const tid = benchTid(slot, game.teams);
		const src =
			tid === undefined
				? undefined
				: (await getTeamInfoBySeason(tid, game.season))?.imgURL;
		if (!src) {
			continue;
		}
		const painted = await paintedLogo(src, { conf: "", ...slot });
		out.push({
			href: painted?.href ?? src,
			at: {
				x: slot.x,
				y: slot.y,
				w: painted?.w ?? slot.w,
				h: painted?.h ?? slot.h,
				rot: slot.rot ?? 0,
			},
		});
	}
	return out;
};

// A LOGO IN A FLOOR'S COLORS: its main (dark) parts in `ink`, its light
// ones in `light` or let go (the floor showing through), a ring round it
// all if the floor has one - fitted to the room in the slot, as a picture
// (a data URL) and its size in feet. Undefined where it can't be made here
// (a browser with no canvas in its worker, a logo that can't be read): the
// logo drawn as it is.
const LIGHT = 200;
const MAX_PX = 640;
const painted = new Map<
	string,
	Promise<{ href: string; w: number; h: number } | undefined>
>();
const paintedLogo = (src: string, slot: CourtConfSlot) => {
	const key = JSON.stringify([
		src,
		slot.w,
		slot.h,
		slot.ink,
		slot.light,
		slot.ring,
		slot.ringW,
		slot.gap,
		slot.gapW,
	]);
	let had = painted.get(key);
	if (!had) {
		had = paint(src, slot).catch(() => undefined);
		painted.set(key, had);
	}
	return had;
};

const rgbOf = (hex: string | undefined, fallback: [number, number, number]) => {
	const m = /^#?([\da-f]{6})$/i.exec(hex ?? "");
	if (!m) {
		return fallback;
	}
	const n = Number.parseInt(m[1]!, 16);
	return [(n >> 16) & 255, (n >> 8) & 255, n & 255] as [number, number, number];
};

// Which of a logo's pixels are its light parts: near white - unless nearly
// all of it is (a light logo), when it is all main parts.
export const lightParts = (data: Uint8ClampedArray): Uint8Array => {
	const light = new Uint8Array(data.length / 4);
	let opaque = 0;
	let dark = 0;
	for (let i = 0; i < light.length; i++) {
		const a = data[i * 4 + 3]!;
		if (a < 128) {
			continue;
		}
		opaque += 1;
		const lum =
			0.299 * data[i * 4]! +
			0.587 * data[i * 4 + 1]! +
			0.114 * data[i * 4 + 2]!;
		if (lum >= LIGHT) {
			light[i] = 1;
		} else {
			dark += 1;
		}
	}
	if (opaque > 0 && dark / opaque < 0.15) {
		light.fill(0);
	} else {
		// (Anti-aliased edges of a light part go with it.)
		for (let i = 0; i < light.length; i++) {
			if (light[i] === 0 && data[i * 4 + 3]! > 0) {
				const lum =
					0.299 * data[i * 4]! +
					0.587 * data[i * 4 + 1]! +
					0.114 * data[i * 4 + 2]!;
				if (lum >= LIGHT) {
					light[i] = 1;
				}
			}
		}
	}
	return light;
};

const paint = async (
	src: string,
	slot: CourtConfSlot,
): Promise<{ href: string; w: number; h: number } | undefined> => {
	// (No colors of the floor's: the logo in its own.)
	if (!slot.ink && !slot.light && !slot.ring) {
		return undefined;
	}
	if (
		typeof OffscreenCanvas === "undefined" ||
		typeof createImageBitmap === "undefined"
	) {
		return undefined;
	}
	const res = await fetch(src, { mode: "cors", credentials: "omit" });
	if (!res.ok) {
		return undefined;
	}
	const bitmap = await createImageBitmap(await res.blob());
	const nw = bitmap.width;
	const nh = bitmap.height;
	if (nw === 0 || nh === 0) {
		return undefined;
	}
	const ringW = slot.ring ? (slot.ringW ?? 0.2) : 0;
	const gapW = slot.ring ? (slot.gapW ?? 0) : 0;
	const pad = ringW + gapW;
	// Feet a pixel of the logo as drawn, and the picture's pixels.
	const ftPer = Math.min(
		Math.max(slot.w - 2 * pad, 0.5) / nw,
		Math.max(slot.h - 2 * pad, 0.5) / nh,
	);
	const k = Math.min(1, MAX_PX / Math.max(nw, nh));
	const lw = Math.max(1, Math.round(nw * k));
	const lh = Math.max(1, Math.round(nh * k));
	const ppf = lw / (nw * ftPer);
	const padPx = Math.round(pad * ppf);
	const W = lw + 2 * padPx;
	const H = lh + 2 * padPx;

	// The logo, its parts in the floor's colors.
	const logo = new OffscreenCanvas(lw, lh);
	const lctx = logo.getContext("2d")!;
	lctx.drawImage(bitmap, 0, 0, lw, lh);
	bitmap.close();
	const img = lctx.getImageData(0, 0, lw, lh);
	const silhouette = new OffscreenCanvas(lw, lh);
	const sctx = silhouette.getContext("2d")!;
	sctx.drawImage(logo, 0, 0);
	const light = lightParts(img.data);
	const ink = rgbOf(slot.ink, [255, 255, 255]);
	const lightRGB = slot.light ? rgbOf(slot.light, [255, 255, 255]) : undefined;
	const d = img.data;
	for (let i = 0; i < light.length; i++) {
		if (light[i]) {
			if (lightRGB) {
				d[i * 4] = lightRGB[0];
				d[i * 4 + 1] = lightRGB[1];
				d[i * 4 + 2] = lightRGB[2];
			} else {
				d[i * 4 + 3] = 0;
			}
		} else {
			d[i * 4] = ink[0];
			d[i * 4 + 1] = ink[1];
			d[i * 4 + 2] = ink[2];
		}
	}
	lctx.putImageData(img, 0, 0);

	const out = new OffscreenCanvas(W, H);
	const ctx = out.getContext("2d")!;
	if (slot.ring && padPx > 0) {
		// The whole logo's shape, grown: the ring out to pad, the gap inside.
		const grown = (r: number, color: string) => {
			const c = new OffscreenCanvas(W, H);
			const cc = c.getContext("2d")!;
			const steps = Math.max(16, Math.ceil(r * 2));
			for (let s = 0; s < steps; s++) {
				const t = (s / steps) * Math.PI * 2;
				for (const f of [1, 0.66, 0.33]) {
					cc.drawImage(
						silhouette,
						padPx + Math.cos(t) * r * f,
						padPx + Math.sin(t) * r * f,
					);
				}
			}
			cc.globalCompositeOperation = "source-in";
			cc.fillStyle = color;
			cc.fillRect(0, 0, W, H);
			return c;
		};
		ctx.drawImage(grown(padPx, slot.ring), 0, 0);
		const gapPx = Math.round(gapW * ppf);
		const inner = grown(gapPx, slot.gap ?? "#000");
		if (slot.gap) {
			ctx.drawImage(inner, 0, 0);
		} else {
			ctx.globalCompositeOperation = "destination-out";
			ctx.drawImage(inner, 0, 0);
			ctx.globalCompositeOperation = "source-over";
		}
		if (!lightRGB) {
			// (The logo's own light parts let go too, inside the ring.)
			ctx.globalCompositeOperation = "destination-out";
			ctx.drawImage(silhouette, padPx, padPx);
			ctx.globalCompositeOperation = "source-over";
		}
	}
	ctx.drawImage(logo, padPx, padPx);
	const blob = await out.convertToBlob({ type: "image/png" });
	const bytes = new Uint8Array(await blob.arrayBuffer());
	let bin = "";
	for (let i = 0; i < bytes.length; i += 0x8000) {
		bin += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
	}
	return {
		href: `data:image/png;base64,${btoa(bin)}`,
		w: W / ppf,
		h: H / ppf,
	};
};
