import type { JerseySkinIds } from "../../common/types.ts";
import {
	ART_JERSEY,
	ART_W,
	kitArtFromPixels,
	kitArtOf,
	loadKitPicture,
	madeInOf,
} from "../views/LiveGame/court3d/kitArt.ts";
import type { PicSource } from "../views/LiveGame/court3d/canvases.ts";
import { letGoOf } from "../views/LiveGame/court3d/letGo.ts";
import { safeColor } from "../../common/uniform.ts";
import { portraitJerseySvg, portraitOf } from "./portraitJersey.ts";
import { toWorker } from "./toWorker.ts";
import { jerseyHash, registerJerseySvg } from "./uniformJersey.ts";

// A TEAM'S JERSEY PICTURE MADE INTO A FACES.JS JERSEY (see portraitJersey.ts
// and portraitJerseys.ts): its home or away picture - the one in the team's
// own color, which faces.js has always dressed its players in - fitted to the
// portrait, kept as a small PNG inside the jersey, and the big picture let go.
// One at a time, a breath between, so a page full of teams doesn't stall.

let queue: Promise<unknown> = Promise.resolve();
const oneAtATime = <T>(f: () => Promise<T>): Promise<T> => {
	const p = queue.then(f);
	queue = p.catch(() => undefined);
	return p;
};
const breath = () =>
	new Promise<void>((resolve) => {
		setTimeout(resolve, 0);
	});

const rgbOf = (hex: string): [number, number, number] => {
	const m = /^#?([\da-f]{6})$/i.exec(hex.trim());
	const n = m ? Number.parseInt(m[1]!, 16) : 0x888888;
	return [(n >> 16) & 255, (n >> 8) & 255, n & 255];
};
const apart = (a: string, b: string) => {
	const x = rgbOf(a);
	const y = rgbOf(b);
	return Math.hypot(x[0] - y[0], x[1] - y[1], x[2] - y[2]);
};

// The color a picture's jersey is made in, from a small copy of it.
const madeInQuick = (img: PicSource, id: string) => {
	const scale = img.width / ART_W;
	const cv = document.createElement("canvas");
	cv.width = ART_W;
	cv.height = Math.round(img.height / scale);
	const g = cv.getContext("2d", { willReadFrequently: true });
	if (!g) {
		return undefined;
	}
	g.drawImage(img, 0, 0, cv.width, cv.height);
	try {
		const data = g.getImageData(0, 0, cv.width, cv.height).data;
		const art = kitArtFromPixels(data, cv.width, cv.height, id);
		return art ? madeInOf(art, ART_JERSEY) : undefined;
	} catch {
		return undefined;
	}
};

export const makePortraitJersey = (
	skins: JerseySkinIds,
	colors: [string, string, string],
): Promise<string | undefined> =>
	oneAtATime(async () => {
		const ids = [skins.away, skins.home].filter(
			(id): id is string => id !== undefined && id !== "",
		);
		const urls = await toWorker("main", "getJerseySkins", ids);
		const pictures: { id: string; img: PicSource }[] = [];
		for (const id of ids) {
			const url = urls[id];
			if (url) {
				try {
					pictures.push({ id, img: await loadKitPicture(url) });
				} catch {
					// (A link that doesn't load: the other, or the plain jersey.)
				}
			}
		}
		let picture = pictures[0];
		if (pictures.length > 1) {
			let best = Infinity;
			for (const p of pictures) {
				const made = madeInQuick(p.img, p.id);
				const d = made ? apart(made, colors[0]) : Infinity;
				if (d < best) {
					best = d;
					picture = p;
				}
			}
		}
		// (The one not taken let go of now: see letGo.ts. The one taken, once
		// read - see kitArtOf.)
		for (const p of pictures) {
			if (p !== picture) {
				letGoOf(p.img);
			}
		}
		if (!picture) {
			return undefined;
		}
		await breath();
		const art = kitArtOf(picture.img, picture.id);
		if (!art) {
			return undefined;
		}
		// (Where the picture doesn't say: the team's colors, as faces.js has
		// them - its first the jersey, its second the trim.)
		const [c0, c1, c2] = colors.map((c) => safeColor(c, "#888888")!);
		const made = portraitOf(art, {
			jersey: c0!,
			trim: c1!.toLowerCase() === c0!.toLowerCase() ? c2! : c1!,
		});
		const cv = document.createElement("canvas");
		cv.width = made.pixels.width;
		cv.height = made.pixels.height;
		const g = cv.getContext("2d");
		if (!g) {
			return undefined;
		}
		g.putImageData(
			new ImageData(made.pixels.data, made.pixels.width, made.pixels.height),
			0,
			0,
		);
		const href = cv.toDataURL("image/png");
		const id = `photo${jerseyHash(`${picture.id}|${colors.join(",")}`)}`;
		registerJerseySvg(
			id,
			portraitJerseySvg({
				href,
				madeIn: made.madeIn,
				trim: made.trim,
				idBase: id,
			}),
		);
		return id;
	});
