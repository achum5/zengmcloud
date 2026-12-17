import clsx from "clsx";
import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import {
	installLinkPreviews,
	useLinkPreviewStore,
	type LinkPreviewShown,
} from "../../util/linkPreview.ts";
import { toWorker } from "../../util/toWorker.ts";
import { useLeagueRefresh } from "../../util/leagueRefresh.ts";
import { useLocal } from "../../util/local.ts";
import {
	linkPreviewKey,
	type LinkPreview,
} from "../../../common/linkPreview.ts";
import { GameCard } from "./GameCard.tsx";
import { PlayerCard } from "./PlayerCard.tsx";
import { TeamCard } from "./TeamCard.tsx";
import { SeasonCard } from "./SeasonCard.tsx";
import { DraftCard } from "./DraftCard.tsx";
import { TradeCard } from "./TradeCard.tsx";
import { FranchiseCard } from "./FranchiseCard.tsx";
import { DayCard } from "./DayCard.tsx";
import { SeriesCard } from "./SeriesCard.tsx";
import { RivalryCard } from "./RivalryCard.tsx";
import { StandingsCard } from "./StandingsCard.tsx";

// THE QUICK LOOK at a link (see util/linkPreview.ts): the card, filled in by
// the worker, by the link. Each one kept till the league moves on.

const MARGIN = 8;
const GAP = 6;
const MAX_KEPT = 100;

const kept = new Map<string, LinkPreview | null>();
const keep = (key: string, preview: LinkPreview | null) => {
	kept.set(key, preview);
	if (kept.size > MAX_KEPT) {
		kept.delete(kept.keys().next().value!);
	}
};

const Card = ({
	preview,
	shown,
}: {
	preview: LinkPreview;
	shown: LinkPreviewShown;
}) => {
	const ref = useRef<HTMLDivElement & HTMLAnchorElement>(null);
	const [place, setPlace] = useState<{ left: number; top: number }>();

	// By the link, kept on screen: under the pointer, over a finger (it's on
	// the link), the other way when there's no room.
	useLayoutEffect(() => {
		const el = ref.current;
		if (!el) {
			return;
		}
		const { width, height } = el.getBoundingClientRect();
		const { rect, touch } = shown;
		const left = Math.max(
			MARGIN,
			Math.min(
				(rect.left + rect.right) / 2 - width / 2,
				window.innerWidth - MARGIN - width,
			),
		);
		const above = rect.top - GAP - height;
		const below = rect.bottom + GAP;
		const roomAbove = above >= MARGIN;
		const roomBelow = below + height <= window.innerHeight - MARGIN;
		let top;
		if (touch) {
			top = roomAbove || !roomBelow ? above : below;
		} else {
			top = roomBelow || !roomAbove ? below : above;
		}
		top = Math.max(MARGIN, Math.min(top, window.innerHeight - MARGIN - height));
		setPlace({ left, top });
	}, [shown, preview]);

	const style = place
		? { left: place.left, top: place.top }
		: { left: 0, top: 0, visibility: "hidden" as const };
	const body =
		preview.kind === "game" ? (
			<GameCard game={preview} simTime={shown.simTime} />
		) : preview.kind === "team" ? (
			<TeamCard t={preview} />
		) : preview.kind === "player" ? (
			<PlayerCard p={preview} />
		) : preview.kind === "season" ? (
			<SeasonCard s={preview} />
		) : preview.kind === "draft" ? (
			<DraftCard d={preview} />
		) : preview.kind === "trade" ? (
			<TradeCard trade={preview} />
		) : preview.kind === "franchise" ? (
			<FranchiseCard f={preview} />
		) : preview.kind === "day" ? (
			<DayCard d={preview} />
		) : preview.kind === "series" ? (
			<SeriesCard s={preview} />
		) : preview.kind === "rivalry" ? (
			<RivalryCard r={preview} />
		) : (
			<StandingsCard s={preview} />
		);

	// (Wider for a page's own sections: a player's ratings and Summary, a
	// trade's lists.)
	const wide =
		preview.kind === "player" ||
		preview.kind === "trade" ||
		preview.kind === "season";
	const wider =
		preview.kind === "team" ||
		preview.kind === "game" ||
		preview.kind === "draft" ||
		preview.kind === "franchise" ||
		preview.kind === "standings" ||
		preview.kind === "series" ||
		preview.kind === "day" ||
		preview.kind === "rivalry";

	// (A game still to come: its two fives and the matchup between them.)
	const widest = preview.kind === "game" && preview.status !== "final";

	// A held card is tapped to open what it shows; a hovered one is only a look.
	return shown.touch ? (
		<a
			ref={ref}
			className={clsx("link-preview link-preview-touch", {
				"link-preview-wide": wide,
				"link-preview-wider": wider,
				"link-preview-widest": widest,
			})}
			href={shown.href}
			style={style}
		>
			{body}
		</a>
	) : (
		<div
			ref={ref}
			className={clsx("link-preview", {
				"link-preview-wide": wide,
				"link-preview-wider": wider,
				"link-preview-widest": widest,
			})}
			role="tooltip"
			style={style}
		>
			{body}
		</div>
	);
};

export const LinkPreviews = () => {
	useEffect(() => {
		installLinkPreviews();
	}, []);

	const shown = useLinkPreviewStore((state) => state.shown);
	const refresh = useLeagueRefresh();
	const { lid } = useLocal(["lid"]);
	const key = shown
		? `${lid}:${refresh}:${linkPreviewKey(shown.target)}`
		: undefined;
	const [loaded, setLoaded] = useState<{
		key: string;
		preview: LinkPreview | null;
	}>();

	useEffect(() => {
		if (!shown || key === undefined) {
			return;
		}
		const have = kept.get(key);
		if (have !== undefined) {
			setLoaded({ key, preview: have });
			return;
		}
		let cancelled = false;
		(async () => {
			const preview =
				(await toWorker("main", "linkPreview", shown.target)) ?? null;
			keep(key, preview);
			if (!cancelled) {
				setLoaded({ key, preview });
			}
		})();
		return () => {
			cancelled = true;
		};
	}, [shown, key]);

	if (!shown || !loaded || loaded.key !== key || !loaded.preview) {
		return null;
	}
	return createPortal(
		<Card preview={loaded.preview} shown={shown} />,
		document.body,
	);
};
