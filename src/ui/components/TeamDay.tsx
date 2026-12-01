import { lazy, Suspense, useEffect, useRef, useState } from "react";
import { toWorker } from "../util/toWorker.ts";
import { useLocal } from "../util/local.ts";
import { useLeagueRefresh } from "../util/leagueRefresh.ts";
import { useTeamDay } from "../views/LiveGame/court3d/teamDay/setting.ts";
import type {
	TeamDay as TeamDayOf,
	TeamDayShown,
} from "../../common/teamDay.ts";
import {
	sceneOf,
	type SceneId,
} from "../views/LiveGame/court3d/teamDay/scenes.ts";
import { gpuHere } from "../views/LiveGame/court3d/gpu/setting.ts";
import { ErrorBoundary } from "./ErrorBoundary.tsx";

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
const TeamDayPicture = ({
	tid,
	seed,
	scene,
	day,
}: {
	tid: number;
	seed: string;
	scene: SceneId;
	day: TeamDayOf;
}) => {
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
				// (If it goes wrong, only the picture does - never the page round
				// it - and it is tried again the next day.)
				<ErrorBoundary local key={`${tid}|${scene}|${seed}`}>
					<Suspense fallback={null}>
						<Stage
							tid={tid}
							seed={seed}
							scene={scene}
							day={day}
							playing={seen && shown}
						/>
					</Suspense>
				</ErrorBoundary>
			) : null}
		</div>
	);
};

// What the team is doing today (see common/teamDay.ts), with the switch on
// (Global Settings, "Team Day 3D", on this device). Asked again when the
// league moves on - not while a sim is running: it holds till the sim stops.
const useTeamDayShown = (tid: number) => {
	const mode = useTeamDay();
	const on = mode !== "off";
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
		return undefined;
	}
	const { day } = shown;
	return {
		shown,
		// (Drawn where it has a place of its own - any day, testing one.)
		scene: hasCard() ? sceneOf(day, mode) : undefined,
		// (The same men in the same seats all day: the day it is about.)
		seed: `${day.kind}|${day.game?.gid ?? ""}|${day.date ?? day.game?.at ?? ""}`,
	};
};

// WHAT THE TEAM IS DOING TODAY, over each of its pages this season: its
// line, "Flying to Denver · at Nuggets tomorrow", and the picture of it, small
// - on the roster, not here: in the room the top of the page leaves (see
// TeamDayScene).
export const TeamDay = ({
	tid,
	picture = true,
}: {
	tid: number;
	picture?: boolean;
}) => {
	const day = useTeamDayShown(tid);
	if (!day) {
		return null;
	}
	return (
		<div className="team-day mb-3" data-kind={day.shown.day.kind}>
			{picture && day.scene ? (
				<TeamDayPicture
					tid={tid}
					seed={day.seed}
					scene={day.scene}
					day={day.shown.day}
				/>
			) : null}
			<div className="team-day-caption">{day.shown.caption}</div>
		</div>
	);
};

// The picture alone, for a page with room of its own for it (the roster's
// top: see Roster/TopStuff.tsx) - laid out there by `className`.
export const TeamDayScene = ({
	tid,
	className,
}: {
	tid: number;
	className: string;
}) => {
	const day = useTeamDayShown(tid);
	if (!day?.scene) {
		return null;
	}
	return (
		<div className={`team-day ${className}`} data-kind={day.shown.day.kind}>
			<TeamDayPicture
				tid={tid}
				seed={day.seed}
				scene={day.scene}
				day={day.shown.day}
			/>
		</div>
	);
};
