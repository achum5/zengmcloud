import { lazy, Suspense, useEffect, useRef, useState } from "react";
import { toWorker } from "../util/toWorker.ts";
import { useLocal } from "../util/local.ts";
import { useLeagueRefresh } from "../util/leagueRefresh.ts";
import { useTeamDay } from "../views/LiveGame/court3d/teamDay/setting.ts";
import type { TeamDayShown } from "../../common/teamDay.ts";
import { gpuHere } from "../views/LiveGame/court3d/gpu/setting.ts";

const Stage = lazy(
	() => import("../views/LiveGame/court3d/teamDay/TeamDayStage.tsx"),
);

// (Only drawn on the graphics card: none without one fit for it.)
let cardHere: boolean | undefined;
const hasCard = () => {
	if (cardHere === undefined) {
		try {
			cardHere =
				gpuHere() && !!document.createElement("canvas").getContext("webgl2");
		} catch {
			cardHere = false;
		}
	}
	return cardHere;
};

// The picture, once it has been on the screen (the 3D court fetched only
// then, after the page has painted), held still while it is off it.
const TeamDayPicture = ({ tid, seed }: { tid: number; seed: string }) => {
	const ref = useRef<HTMLDivElement | null>(null);
	const [seen, setSeen] = useState(false);
	const [wanted, setWanted] = useState(false);
	const [shown, setShown] = useState(
		typeof document === "undefined" || !document.hidden,
	);
	const [narrow, setNarrow] = useState(false);
	useEffect(() => {
		const el = ref.current;
		if (!el) {
			return;
		}
		const measure = () => {
			setNarrow(el.clientWidth < 560);
		};
		measure();
		const sized = new ResizeObserver(measure);
		sized.observe(el);
		const watched = new IntersectionObserver(
			(entries) => {
				setSeen(entries.some((e) => e.isIntersecting));
			},
			{ threshold: 0.2 },
		);
		watched.observe(el);
		const onShown = () => {
			setShown(!document.hidden);
		};
		document.addEventListener("visibilitychange", onShown);
		return () => {
			sized.disconnect();
			watched.disconnect();
			document.removeEventListener("visibilitychange", onShown);
		};
	}, []);
	useEffect(() => {
		if (!seen || wanted) {
			return;
		}
		let timer: ReturnType<typeof setTimeout> | undefined;
		const frame = requestAnimationFrame(() => {
			timer = setTimeout(() => {
				setWanted(true);
			}, 0);
		});
		return () => {
			cancelAnimationFrame(frame);
			clearTimeout(timer);
		};
	}, [seen, wanted]);
	return (
		<div
			ref={ref}
			className="team-day-picture"
			style={{ aspectRatio: narrow ? "4 / 3" : "16 / 9" }}
		>
			{wanted ? (
				<Suspense fallback={null}>
					<Stage tid={tid} seed={seed} playing={seen && shown} />
				</Suspense>
			) : null}
		</div>
	);
};

// WHAT THE TEAM IS DOING TODAY, over each of its pages this season (Global
// Settings, "Team Day 3D", on this device): its line, "Flying to Denver · at
// Nuggets tomorrow" (see common/teamDay.ts). Asked again when the league
// moves on - not while a sim is running: it holds till the sim stops.
export const TeamDay = ({ tid }: { tid: number }) => {
	const on = useTeamDay();
	const { gameSimInProgress } = useLocal(["gameSimInProgress"]);
	const refresh = useLeagueRefresh();
	const [shown, setShown] = useState<TeamDayShown>();
	useEffect(() => {
		if (!on || gameSimInProgress) {
			return;
		}
		let live = true;
		(async () => {
			try {
				const got = await toWorker("main", "getTeamDay", tid);
				if (live) {
					setShown(got);
				}
			} catch {
				// (Nothing to show.)
			}
		})();
		return () => {
			live = false;
		};
	}, [on, tid, refresh, gameSimInProgress]);

	if (!on || !shown || shown.day.tid !== tid) {
		return null;
	}
	const { day } = shown;
	// (The same men in the same seats all day: the day it is about.)
	const seed = `${day.kind}|${day.game?.gid ?? ""}|${day.date ?? day.game?.at ?? ""}`;
	return (
		<div className="team-day mb-3" data-kind={day.kind}>
			{day.kind === "plane" && hasCard() ? (
				<TeamDayPicture tid={tid} seed={seed} />
			) : null}
			<div className="team-day-caption">{shown.caption}</div>
		</div>
	);
};
