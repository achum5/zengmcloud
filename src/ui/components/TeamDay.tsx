import {
	lazy,
	Suspense,
	useEffect,
	useLayoutEffect,
	useRef,
	useState,
} from "react";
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
import { blankIn, inkOf, type Box } from "./teamDayBlank.ts";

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
// then, after the page has painted), held still while it is off it - the
// size of the box it is put in.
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
	useEffect(() => {
		const el = ref.current;
		if (!el) {
			return;
		}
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
		<div ref={ref} className="team-day-picture">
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

// WHAT THE TEAM IS DOING TODAY, in 3D, on its roster this season: in the
// blank its top leaves (see blankIn) - its parent positioned, so it moves
// nothing - and not at all if there is none big enough for it.
export const TeamDayScene = ({ tid }: { tid: number }) => {
	const day = useTeamDayShown(tid);
	const ref = useRef<HTMLDivElement | null>(null);
	const [box, setBox] = useState<Box>();
	const on = day?.scene !== undefined;
	useLayoutEffect(() => {
		const self = ref.current;
		const room = self?.parentElement;
		if (!on || !self || !room) {
			return;
		}
		let frame: number | undefined;
		const measure = () => {
			frame = undefined;
			const at = room.getBoundingClientRect();
			const left = at.left + room.clientLeft;
			const top = at.top + room.clientTop;
			const got = blankIn(
				{
					left,
					top,
					right: left + room.clientWidth,
					bottom: top + room.clientHeight,
				},
				inkOf(room, self),
			);
			const next = got
				? {
						x: Math.round(got.x - left),
						y: Math.round(got.y - top),
						w: Math.floor(got.w),
						h: Math.floor(got.h),
					}
				: undefined;
			setBox((was) =>
				was?.x === next?.x &&
				was?.y === next?.y &&
				was?.w === next?.w &&
				was?.h === next?.h
					? was
					: next,
			);
		};
		const soon = () => {
			frame ??= requestAnimationFrame(measure);
		};
		measure();
		const sized = new ResizeObserver(soon);
		sized.observe(room);
		// (What is in it changed - a line longer, a button more - but not
		// its size; never the picture's own.)
		const changed = new MutationObserver((records) => {
			if (records.some((r) => !self.contains(r.target))) {
				soon();
			}
		});
		changed.observe(room, {
			subtree: true,
			childList: true,
			characterData: true,
		});
		window.addEventListener("resize", soon);
		void document.fonts?.ready.then(soon);
		return () => {
			sized.disconnect();
			changed.disconnect();
			window.removeEventListener("resize", soon);
			if (frame !== undefined) {
				cancelAnimationFrame(frame);
			}
		};
	}, [on]);
	if (!day?.scene) {
		return null;
	}
	return (
		<div
			ref={ref}
			className="team-day-blank"
			data-kind={day.shown.day.kind}
			style={
				box
					? { left: box.x, top: box.y, width: box.w, height: box.h }
					: { display: "none" }
			}
		>
			{box ? (
				<TeamDayPicture
					tid={tid}
					seed={day.seed}
					scene={day.scene}
					day={day.shown.day}
				/>
			) : null}
		</div>
	);
};
