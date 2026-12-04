import { useEffect, useRef, useState } from "react";
import type { ArenaLooks, BannerHonor } from "../../common/types.ts";
import { BANNER_SHAPES } from "../../common/realBanners.ts";
import { toWorker } from "../util/toWorker.ts";

// A TEAM'S BANNERS IN ITS OWN STYLE, ON A PAGE: the ones it hangs in its
// building (see court3d/bannerStyle.ts), painted flat - for the pages that
// show its championships and retired numbers. Only for a team with a style
// of its own from Team Info; the pages show their own pictures otherwise.

type Painter = typeof import("../views/LiveGame/court3d/bannerStyle.ts");
type Face = import("../views/LiveGame/court3d/bannerStyle.ts").BannerFace;

export type TeamBanners = {
	looks: ArenaLooks;
	team: {
		abbrev: string;
		region: string;
		name: string;
		colors: [string, string, string];
		imgURL?: string;
	};
	logos: Map<string, HTMLCanvasElement>;
	painter: Painter;
	shapes: Record<string, { aspect: number; ft: number }>;
};

// (The league's trophy on a banner: its longer side, px.)
const TROPHY_PX = 512;

const load = async (tid: number): Promise<TeamBanners | undefined> => {
	const data = await toWorker("main", "getTeamBanners", tid);
	if (!data) {
		return undefined;
	}
	// (The painter rides with the 3D game: only fetched for a team that has
	// a style.)
	const [painter, { logoPicture }] = await Promise.all([
		import("../views/LiveGame/court3d/bannerStyle.ts"),
		import("../views/LiveGame/court3d/logoPicture.ts"),
	]);
	const set = data.looks.bannerStyle;
	const urls = [
		...new Set(painter.bannerLogoURLs(data.looks, data.team.imgURL)),
	];
	const [pics, , trophy] = await Promise.all([
		Promise.all(urls.map((u) => logoPicture(u).catch(() => undefined))),
		painter.loadBannerFonts(set),
		painter.bannersWantTrophy(set)
			? toWorker("main", "getLeagueTrophy", undefined)
					.then(async (got) => {
						// (Typed as a promise of one: it's the url.)
						const url = await got;
						return url ? logoPicture(url, TROPHY_PX) : undefined;
					})
					.catch(() => undefined)
			: undefined,
	]);
	const logos = new Map<string, HTMLCanvasElement>();
	urls.forEach((u, i) => {
		const pic = pics[i];
		if (pic) {
			logos.set(u, pic);
		}
	});
	if (trophy) {
		logos.set(painter.LEAGUE_TROPHY, trophy);
	}
	return { ...data, logos, painter, shapes: BANNER_SHAPES };
};

// The team's banners: undefined until read, null if it has no style of its
// own (or they can't be painted). `key`: anything that, changed, means
// they're read again.
export const useTeamBanners = (tid: number | undefined, key = "") => {
	const [got, setGot] = useState<TeamBanners | null | undefined>();
	useEffect(() => {
		let alive = true;
		if (tid === undefined || tid < 0) {
			setGot(null);
			return;
		}
		void load(tid)
			.catch(() => undefined)
			.then((b) => {
				if (alive) {
					setGot(b ?? null);
				}
			});
		return () => {
			alive = false;
		};
	}, [tid, key]);
	return got;
};

// The banners for just these of what it has hung.
const facesOf = (
	b: TeamBanners,
	honors: BannerHonor[],
	retired: ArenaLooks["retired"],
): Face[] =>
	b.painter.styledBanners({ ...b.looks, honors, retired }, b.team, b.logos);

// The banner for one title (of a kind), if it has one in its style.
export const honorBanner = (
	b: TeamBanners | null | undefined,
	kind: BannerHonor["kind"],
	season: number,
): Face | undefined => {
	if (!b?.looks.bannerStyle?.[kind]) {
		return undefined;
	}
	const honors = (b.looks.honors ?? []).filter(
		(h) => h.kind === kind && h.season === season,
	);
	return honors.length > 0 ? facesOf(b, honors, [])[0] : undefined;
};

// How many titles (of a kind) its style puts on a banner.
export const honorsPer = (
	b: TeamBanners | null | undefined,
	kind: BannerHonor["kind"],
) => Math.max(1, b?.looks.bannerStyle?.[kind]?.per ?? 1);

// Its banners for titles of a kind as they hang (a style that puts several
// on one).
export const honorBanners = (
	b: TeamBanners | null | undefined,
	kind: BannerHonor["kind"],
	seasons: Set<number>,
): Face[] => {
	if (!b?.looks.bannerStyle?.[kind]) {
		return [];
	}
	const honors = (b.looks.honors ?? []).filter(
		(h) => h.kind === kind && seasons.has(h.season),
	);
	return honors.length > 0 ? facesOf(b, honors, []) : [];
};

// How tall the first of the several a style puts on a banner is drawn, in
// its units from the top (to show one alone, cut from the rest), if it puts
// several down it.
export const firstOfSeveral = (
	b: TeamBanners | null | undefined,
	kind: BannerHonor["kind"],
) => {
	const style = b?.looks.bannerStyle?.[kind];
	if (!style || (style.per ?? 1) <= 1) {
		return undefined;
	}
	const each = style.rows.find((r) => r.t === "each");
	return each?.t === "each" && each.dy && (each.cols ?? 1) <= 1
		? each.y + each.dy
		: undefined;
};

// How many numbers its style puts on a banner.
export const retiredPer = (b: TeamBanners | null | undefined) =>
	Math.max(1, b?.looks.bannerStyle?.retired?.per ?? 1);

// The banner for one retired number (in a style one to a banner).
export const retiredBanner = (
	b: TeamBanners | null | undefined,
	number: string,
	seasonRetired: number,
): Face | undefined => {
	if (!b?.looks.bannerStyle?.retired || retiredPer(b) > 1) {
		return undefined;
	}
	const retired = b.looks.retired.filter(
		(r) =>
			r.number === number &&
			(r.season === undefined || r.season === seasonRetired),
	);
	return retired.length > 0
		? facesOf(b, [], retired.slice(0, 1))[0]
		: undefined;
};

// Its retired numbers' banners as they hang (a style that puts several on
// one).
export const retiredBanners = (b: TeamBanners | null | undefined): Face[] =>
	b?.looks.bannerStyle?.retired ? facesOf(b, [], b.looks.retired) : [];

// How wide a banner is drawn on a page, in px for each foot of the real
// one: banners keep their real sizes against each other (a title 11 ft
// across is that much wider than a number 6 ft across), big enough that
// their smallest words read.
export const BANNER_PX_PER_FT = 30;

// Px per foot for banners in the element given to `ref`:
// BANNER_PX_PER_FT, or less on a narrow screen, so `cols` banners 6 ft
// across still fit in a row.
export const useBannerScale = (most = BANNER_PX_PER_FT, cols = 2, gap = 12) => {
	const [el, ref] = useState<HTMLElement | null>(null);
	const [pxPerFt, setPxPerFt] = useState(most);
	useEffect(() => {
		if (!el) {
			return;
		}
		const update = () => {
			const w = el.clientWidth;
			if (w > 0) {
				setPxPerFt(
					Math.min(most, Math.floor((w - gap * (cols - 1)) / (6 * cols))),
				);
			}
		};
		update();
		const observer = new ResizeObserver(update);
		observer.observe(el);
		return () => {
			observer.disconnect();
		};
	}, [el, most, cols, gap]);
	return { ref, pxPerFt };
};

// A banner's width on a page, px.
export const bannerWidth = (b: TeamBanners, face: Face, pxPerFt: number) =>
	Math.round((b.shapes[face.shape]?.ft ?? 6) * (face.scale || 1) * pxPerFt);

export const BannerPicture = ({
	b,
	face,
	pxPerFt = BANNER_PX_PER_FT,
	shrink = true,
	cut,
	className,
	title,
}: {
	b: TeamBanners;
	face: Face;
	pxPerFt?: number;
	// Narrower if its box is (false: as wide, past its box's sides).
	shrink?: boolean;
	// Only its top this many units down (see firstOfSeveral).
	cut?: number;
	className?: string;
	title?: string;
}) => {
	const ref = useRef<HTMLCanvasElement>(null);
	const full = b.shapes[face.shape]?.aspect ?? 1.5;
	const aspect = cut ? Math.min(full, cut / 100) : full;
	const width = bannerWidth(b, face, pxPerFt);
	useEffect(() => {
		const canvas = ref.current;
		const ctx = canvas?.getContext("2d");
		if (!canvas || !ctx) {
			return;
		}
		const px = (width * (window.devicePixelRatio || 1)) / 100;
		canvas.width = Math.round(100 * px);
		canvas.height = Math.round(100 * aspect * px);
		ctx.clearRect(0, 0, canvas.width, canvas.height);
		face.paint(ctx, px);
	}, [face, width, aspect]);
	return (
		<canvas
			ref={ref}
			className={className}
			role="img"
			aria-label={title}
			title={title}
			style={{
				width,
				maxWidth: shrink ? "100%" : undefined,
				flexShrink: shrink ? undefined : 0,
				aspectRatio: `1 / ${aspect}`,
				height: "auto",
				display: "block",
			}}
		/>
	);
};
