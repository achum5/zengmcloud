import type { PicCanvas } from "./canvases.ts";
import {
	useCallback,
	useEffect,
	useLayoutEffect,
	useMemo,
	useRef,
	useState,
	type RefObject,
} from "react";
import type { PlayerFace } from "../../../util/playerFaces.ts";
import type { ReplayLooks } from "../../../../common/types.ts";
import { picturesOf } from "./logoPicture.ts";
import { kitArtsFor, kitSkinChoices, type KitArt } from "./kitArt.ts";
import { toWorker } from "../../../util/toWorker.ts";
import type { Stakes } from "./director.ts";
import { stakesOf, type SeriesBox } from "./courtInput.ts";
import { eventsMatchRoster } from "./rosterMatch.ts";
import { STING_SLANT, STING_W } from "./broadcastFrames.ts";
import type { Wants } from "./stageCourt.ts";

// THE PAGE'S SIDE OF A 3D GAME, for any sport (see Court3D, Field3D): what
// every sport's picture does the same way round the picture itself - the
// game's stakes, each side's uniform pictures and the home team's ads, the
// picture's size, and its frames.

// A playoff game's stakes, as they stood going into it (see stakesOf) - read
// once a game (a new `gid`, again): the box score's series records take this
// game in once it is over.
export type { SeriesBox };
export const useStakes = (
	gid: number | undefined,
	bs: SeriesBox,
): Stakes | undefined =>
	useMemo(
		() => stakesOf(bs),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[gid],
	);

// THE GAME STAGED, off the page's thread (see stager.ts) - the picture dark
// (or on whatever is shown meanwhile) till it is. THE EVENTS HAVE TO BE
// THIS GAME'S. When the game on the page changes under it - a league-mate
// starts another game while this device is following one - the new game's
// events can arrive a render ahead of its box score, and staging them
// against the previous game's roster puts men on the floor the picture has
// never heard of (the court's field report: a crash in the free throw
// lineup). So it waits for the two to agree (`matched`) - and if they never
// do, gives the game back to the page (`onFail`). Staged again whenever the
// events, the roster or `key` (whatever else it is staged from) change; a
// staging that breaks gives the game back to the page too, rather than
// leaving it waiting on a picture that will never play. `onStaged`: the
// moment it is. A game staged a part at a time (see stageCourt.ts) comes as
// far as it is staged, and again, further on, each time a part is in
// (`onMore` then) - told through `w` (and no longer once the page lets go).
// `wants`: what of it the page wants staged by now (see stageCourt.ts
// PACED) - undefined, all of it.
const ROSTER_WAIT = 5000;
export type StagedWatch<T> = {
	more: (tl: T) => void;
	fail: (error: unknown) => void;
	signal: AbortSignal;
	wants: () => Wants | undefined;
};
// WHAT THE STAGING TELLS THE PAGE GOES THROUGH A SINK, EMPTIED WHEN THE PAGE
// LETS GO. A staging lives on past the page that asked for it (kept for the
// same game asked for again, staged on to its end meanwhile - see
// stageCourt.ts), and the page's own calls handed to it hold all the page
// ever made: a game left before it was all staged was held whole into the
// next game watched. The calls it is handed are made here, apart from any
// page (a call holds the whole of where it was made), and hold only the
// sink - nothing once the page has gone.
type Sink<T> = {
	on?: {
		more: (tl: T) => void;
		staged: (tl: T) => void;
		fail: (error: unknown) => void;
		wants: () => Wants | undefined;
	};
};
const watchInto = <T>(sink: Sink<T>, signal: AbortSignal): StagedWatch<T> => ({
	more: (tl) => sink.on?.more(tl),
	fail: (error) => sink.on?.fail(error),
	signal,
	wants: () => sink.on?.wants(),
});
const answerInto = <T>(answer: Promise<T>, sink: Sink<T>) => {
	answer.then(
		(tl) => sink.on?.staged(tl),
		(error: unknown) => sink.on?.fail(error),
	);
};
export const useStaged = <T>(
	events: any[] | undefined,
	roster: { pid: number }[],
	key: string,
	stage: (w: StagedWatch<T>) => Promise<T>,
	what: string,
	onFail: (() => void) | undefined,
	onStaged?: (tl: T) => void,
	onMore?: (tl: T) => void,
	wants?: () => Wants | undefined,
): { timeline: T | undefined; matched: boolean } => {
	const [timeline, setTimeline] = useState<T>();
	const [matched, setMatched] = useState(false);
	const onFailRef = useRef(onFail);
	onFailRef.current = onFail;
	const stageRef = useRef(stage);
	stageRef.current = stage;
	const onStagedRef = useRef(onStaged);
	onStagedRef.current = onStaged;
	const onMoreRef = useRef(onMore);
	onMoreRef.current = onMore;
	const wantsRef = useRef(wants);
	wantsRef.current = wants;
	useEffect(() => {
		setTimeline(undefined);
		setMatched(false);
		if (!events || events.length === 0) {
			return;
		}
		if (!eventsMatchRoster(events, roster)) {
			const id = setTimeout(() => onFailRef.current?.(), ROSTER_WAIT);
			return () => clearTimeout(id);
		}
		setMatched(true);
		const off = new AbortController();
		const sink: Sink<T> = {
			on: {
				more: (tl) => {
					setTimeline(tl);
					onMoreRef.current?.(tl);
				},
				staged: (tl) => {
					setTimeline(tl);
					onStagedRef.current?.(tl);
				},
				fail: (error) => {
					console.error(`3D ${what} failed to compile`, error);
					onFailRef.current?.();
				},
				wants: () => wantsRef.current?.(),
			},
		};
		answerInto(stageRef.current(watchInto(sink, off.signal)), sink);
		return () => {
			sink.on = undefined;
			off.abort();
		};
	}, [events, roster, key, what]);
	return { timeline, matched };
};

// Each side's uniform drawn from a picture, if its team has one (see
// kitArt.ts kitArtsFor) - on the page's own thread (the 3D court works its
// own out: see courtLooks.ts). Loaded once a game.
export const useKitArts = (
	gid: number | undefined,
	teams: any,
	away: any,
	home: any,
): [KitArt?, KitArt?] => {
	const [arts, setArts] = useState<[KitArt?, KitArt?]>([]);
	useEffect(() => {
		const now: any[] = Array.isArray(teams) ? teams : [];
		const choices = kitSkinChoices(away, home, [
			now[1]?.jerseySkins?.away,
			now[0]?.jerseySkins?.home,
		]);
		if (choices.every((ids) => ids.length === 0)) {
			setArts([]);
			return;
		}
		let alive = true;
		void (async () => {
			const made = await kitArtsFor(
				choices,
				async (ids) => await toWorker("main", "getJerseySkins", ids),
			);
			if (alive) {
				setArts(made);
			}
		})();
		return () => {
			alive = false;
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [gid]);
	return arts;
};

// The home team's own pictures for its ads, once loaded (see adsFor) - each
// no bigger than `px` across.
export const useAdPictures = (
	ads: { imageURL?: string }[] | undefined,
	px?: number,
): Map<string, PicCanvas> => {
	const adURLs = (ads ?? [])
		.map((a) => a.imageURL)
		.filter((u): u is string => !!u)
		.join("\n");
	const [pictures, setPictures] = useState<Map<string, PicCanvas>>(
		() => new Map(),
	);
	useEffect(() => {
		const urls = adURLs ? adURLs.split("\n") : [];
		if (urls.length === 0) {
			return;
		}
		let alive = true;
		void picturesOf(urls, px).then((got) => {
			if (alive) {
				setPictures(got);
			}
		});
		return () => {
			alive = false;
		};
	}, [adURLs, px]);
	return pictures;
};

// THE PLAYERS' FACES, as they come in (see FaceLoader) - or, a replay, the
// faces of that night, here already. Till his is in, a player has a plain
// head and an average build. `also`: whatever more a sport makes of a face
// once it is in (the court draws his head from it) - `current` saying it
// is still the one he has, `bump` that there is something new to draw.
export const useFaces = (
	looksThen: ReplayLooks | undefined,
	roster: { pid: number }[],
	also?: (
		pid: number,
		face: PlayerFace | null,
		current: () => boolean,
		bump: () => void,
	) => void,
	// Each face as it is to be drawn here, from what came in (the same one
	// back for the same one in, each time).
	shape?: (pid: number, face: PlayerFace) => PlayerFace,
): {
	faces: RefObject<Map<number, PlayerFace | null>>;
	facesVersion: number;
	onFace: (pid: number, face: PlayerFace | null) => void;
} => {
	const faces = useRef(new Map<number, PlayerFace | null>());
	const [facesVersion, setFacesVersion] = useState(0);
	const alsoRef = useRef(also);
	alsoRef.current = also;
	const shapeRef = useRef(shape);
	shapeRef.current = shape;
	const onFace = useCallback((pid: number, raw: PlayerFace | null) => {
		const face = raw && shapeRef.current ? shapeRef.current(pid, raw) : raw;
		if (faces.current.get(pid) === face) {
			return;
		}
		faces.current.set(pid, face);
		const bump = () => {
			setFacesVersion((v) => v + 1);
		};
		bump();
		alsoRef.current?.(pid, face, () => faces.current.get(pid) === face, bump);
	}, []);
	useEffect(() => {
		if (!looksThen) {
			return;
		}
		for (const p of roster) {
			const then = looksThen.players[p.pid];
			if (then) {
				onFace(p.pid, then);
			}
		}
	}, [looksThen, roster, onFace]);
	return { faces, facesVersion, onFace };
};

// The picture's size, as laid out on the page (CSS px) - and kept up with.
export const useViewSize = (
	wrapRef: RefObject<HTMLDivElement | null>,
): { w: number; h: number } => {
	const [size, setSize] = useState({ w: 640, h: 360 });
	useLayoutEffect(() => {
		const el = wrapRef.current;
		if (!el) {
			return;
		}
		const measure = () => {
			setSize({ w: el.clientWidth, h: el.clientHeight });
		};
		measure();
		const observer = new ResizeObserver(measure);
		observer.observe(el);
		return () => {
			observer.disconnect();
		};
	}, [wrapRef]);
	return size;
};
// Narrower than this (CSS px), the picture is squarer (see each sport's).
export const NARROW_W = 560;

// (The frames, dips and holds: the court's own, off the page with it - see
// broadcastFrames.ts.)
export * from "./broadcastFrames.ts";

// The wipe this frame: the band in the colors of the side whose play it is
// (`side`) across the picture by `sting` (0 to 1; undefined, off it) - from
// all the way off its left to all the way off its right, the slant and all
// - and the REPLAY tag up while a replay shows, once the wipe is most of the
// way across. (`w`, `h`: the picture's size, CSS px.)
export const showWipe = (
	bands: [HTMLDivElement | null, HTMLDivElement | null],
	tag: HTMLDivElement | null,
	sting: number | undefined,
	side: 0 | 1,
	replay: boolean,
	w: number,
	h: number,
) => {
	for (const s of [0, 1] as const) {
		const band = bands[s];
		if (!band) {
			continue;
		}
		const on = sting !== undefined && s === side;
		const show = on ? "flex" : "none";
		if (band.style.display !== show) {
			band.style.display = show;
		}
		if (on && sting !== undefined) {
			const off = (50 * h * Math.tan((STING_SLANT * Math.PI) / 180)) / w;
			const from = -STING_W - off;
			const to = 100 + off;
			const x = ((from + (to - from) * sting) * w) / 100;
			const tr = `translate3d(${x.toFixed(1)}px,0,0) skewX(${-STING_SLANT}deg)`;
			if (band.style.transform !== tr) {
				band.style.transform = tr;
			}
		}
	}
	if (tag) {
		const show =
			replay && (sting === undefined || sting > 0.75) ? "block" : "none";
		if (tag.style.display !== show) {
			tag.style.display = show;
		}
	}
};

// An element's opacity, set only when it is not that already.
export const setOpacity = (el: HTMLElement | null, o: number | string) => {
	if (el && el.style.opacity !== String(o)) {
		el.style.opacity = String(o);
	}
};

// WHERE SOMETHING OVER THE PICTURE IS (the score bug, the caption): its box
// as shares of the picture - or nothing, not laid out.
export type Box = { x0: number; x1: number; y0: number; y1: number };
export const boxOf = (
	wrap: HTMLElement | null,
	el: Element | null | undefined,
): Box | undefined => {
	if (!wrap || !el) {
		return undefined;
	}
	const w = wrap.getBoundingClientRect();
	const b = el.getBoundingClientRect();
	if (w.width <= 0 || w.height <= 0 || b.width <= 0 || b.height <= 0) {
		return undefined;
	}
	return {
		x0: (b.left - w.left) / w.width,
		x1: (b.right - w.left) / w.width,
		y0: (b.top - w.top) / w.height,
		y1: (b.bottom - w.top) / w.height,
	};
};
export const captionOf = (wrap: HTMLElement | null) =>
	wrap?.querySelector<HTMLElement>(".court3d-caption") ?? null;

// The line across the top (see Overlays' Caption) goes faint while the ball
// is behind it (`ball`, on the picture as shares of it - a shot or a kick
// arcing up from the far side) and comes back as it drops; and is off the
// picture through a replay, the way a broadcast shows one clean but for
// its REPLAY tag. (`box`: where it is - see boxOf.)
const CAPTION_FAINT = 0.18;
export const showCaption = (
	el: HTMLElement | null,
	box: Box | undefined,
	ball: { x: number; y: number } | undefined,
	replay: boolean,
) => {
	if (!el) {
		return;
	}
	const faint =
		box !== undefined &&
		ball !== undefined &&
		ball.x > box.x0 - 0.02 &&
		ball.x < box.x1 + 0.02 &&
		ball.y > box.y0 - 0.02 &&
		ball.y < box.y1 + 0.03;
	const o = replay ? "0" : faint ? String(CAPTION_FAINT) : "";
	if (el.style.opacity !== o) {
		el.style.opacity = o;
	}
};
