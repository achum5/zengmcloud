import type { PicCanvas } from "../views/LiveGame/court3d/canvases.ts";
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
	logos: Map<string, PicCanvas>;
	painter: Painter;
	aspects: Record<string, number>;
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
	const logos = new Map<string, PicCanvas>();
	urls.forEach((u, i) => {
		const pic = pics[i];
		if (pic) {
			logos.set(u, pic);
		}
	});
	if (trophy) {
		logos.set(painter.LEAGUE_TROPHY, trophy);
	}
	const aspects = Object.fromEntries(
		Object.entries(BANNER_SHAPES).map(([k, v]) => [k, v.aspect]),
	);
	return { ...data, logos, painter, aspects };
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

// (Px: as wide as `width`, or as tall as `height`.)
export const BannerPicture = ({
	b,
	face,
	width: wide,
	height: tall,
	cut,
	className,
	title,
}: {
	b: TeamBanners;
	face: Face;
	width?: number;
	height?: number;
	// Only its top this many units down (see firstOfSeveral).
	cut?: number;
	className?: string;
	title?: string;
}) => {
	const ref = useRef<HTMLCanvasElement>(null);
	const full = b.aspects[face.shape] ?? 1.5;
	const aspect = cut ? Math.min(full, cut / 100) : full;
	const width = Math.round(wide ?? (tall ?? 100) / aspect);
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
			style={{ width, height: width * aspect, display: "block" }}
		/>
	);
};
