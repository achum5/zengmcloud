import { lazy, Suspense, useEffect, useRef, useState } from "react";
import { toWorker } from "../util/toWorker.ts";
import { useLocal } from "../util/local.ts";
import { useQuality } from "../views/LiveGame/court3d/useQuality.ts";
import { useLeagueRefresh } from "../util/leagueRefresh.ts";
import { teamDayMode } from "../views/LiveGame/court3d/teamDay/setting.ts";
import type {
	TeamDay as TeamDayOf,
	TeamDayShown,
} from "../../common/teamDay.ts";
import {
	sceneOf,
	type SceneId,
} from "../views/LiveGame/court3d/teamDay/scenes.ts";
import { gpuHere } from "../views/LiveGame/court3d/gpu/setting.ts";
import { freeCard } from "../views/LiveGame/court3d/gpu/cardFree.ts";
import { ErrorBoundary } from "./ErrorBoundary.tsx";
import { blankIn, inkOf, type Box } from "./teamDayBlank.ts";
import { idleSlice, onTouched, whenQuiet } from "./teamDayQuiet.ts";

const stageModule = () =>
	import("../views/LiveGame/court3d/teamDay/TeamDayStage.tsx");
const Stage = lazy(stageModule);

// (Only drawn on the graphics card: none without one fit for it.)
let cardHere: boolean | undefined;
const hasCard = () => {
	if (cardHere === undefined) {
		try {
			const gl = gpuHere()
				? document.createElement("canvas").getContext("webgl2")
				: null;
			cardHere = !!gl;
			// (Only asked whether there is one: let go of now, not whenever the
			// page's memory is next cleared through - see cardFree.ts.)
			if (gl) {
				freeCard(gl);
			}
		} catch {
			cardHere = false;
		}
	}
	return cardHere;
};

// (How long after something is done on the page - a tap, a scroll - the
// picture is held still, ms.)
const HOLD_MS = 800;

// Something done on the page lately (see HOLD_MS): true till it has been
// quiet that long again.
const useTouched = () => {
	const [touched, setTouched] = useState(false);
	useEffect(() => {
		let timer: ReturnType<typeof setTimeout> | undefined;
		const off = onTouched(() => {
			setTouched(true);
			clearTimeout(timer);
			timer = setTimeout(() => {
				setTouched(false);
			}, HOLD_MS);
		});
		return () => {
			off();
			clearTimeout(timer);
		};
	}, []);
	return touched;
};

// The picture, once it has been on the screen - the page done putting
// itself together and quiet a moment, what it is made of fetched and made
// ahead in the page's spare moments (see readyAhead) - held still while it
// is off it, while something is done on the page (a tap, a scroll) and while
// a sim runs: the size of the box it is put in.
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
	// Its picture up: till then nothing of it to see, not even its box.
	const [up, setUp] = useState(false);
	const touched = useTouched();
	const { gameSimInProgress } = useLocal(["gameSimInProgress"]);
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
		if (!seen || wanted || !shown || gameSimInProgress) {
			return;
		}
		const stop = new AbortController();
		void (async () => {
			try {
				await whenQuiet(600, stop.signal);
				const { readyAhead } = await stageModule();
				await readyAhead(scene, idleSlice);
				await whenQuiet(300, stop.signal);
				if (!stop.signal.aborted) {
					setWanted(true);
				}
			} catch {
				// (Off the screen again, or no longer this day's: see above.)
			}
		})();
		return () => {
			stop.abort();
		};
	}, [seen, wanted, shown, gameSimInProgress, scene]);
	return (
		<div ref={ref} className="team-day-picture" data-up={up ? "" : undefined}>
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
							held={!seen || !shown || touched || !!gameSimInProgress}
							onShown={() => {
								setUp(true);
							}}
						/>
					</Suspense>
				</ErrorBoundary>
			) : null}
		</div>
	);
};

// What the team is doing today (see common/teamDay.ts), asked once the page
// is quiet a moment. Asked again when the league moves on - not while a sim
// is running: it holds till the sim stops.
const useTeamDayShown = (tid: number) => {
	const mode = teamDayMode();
	const { gameSimInProgress } = useLocal(["gameSimInProgress"]);
	const refresh = useLeagueRefresh();
	const [shown, setShown] = useState<TeamDayShown>();
	useEffect(() => {
		if (gameSimInProgress) {
			return;
		}
		const stop = new AbortController();
		(async () => {
			try {
				// (Once the page is done putting itself together.)
				await whenQuiet(400, stop.signal);
				const got = await toWorker("main", "getTeamDay", tid);
				if (!stop.signal.aborted) {
					// (The same as it was - a pick in the draft, a game
					// elsewhere: the picture goes on as it is, not made again.)
					setShown((was) =>
						was && got && JSON.stringify(was) === JSON.stringify(got)
							? was
							: got,
					);
				}
			} catch {
				// (Nothing to show.)
			}
		})();
		return () => {
			stop.abort();
		};
	}, [tid, refresh, gameSimInProgress]);
	if (!shown || shown.day.tid !== tid) {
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
export const TeamDayScene = ({ tid }: { tid: number }) =>
	useQuality().pages3d ? <DayScene tid={tid} /> : null;
const DayScene = ({ tid }: { tid: number }) => {
	const day = useTeamDayShown(tid);
	const ref = useRef<HTMLDivElement | null>(null);
	const [box, setBox] = useState<Box>();
	const on = day?.scene !== undefined;
	useEffect(() => {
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
		// (In a frame of its own: the page's layout not held up for it.)
		soon();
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
					// (Another day, another picture: made ready again first.)
					key={`${tid}|${day.scene}|${day.seed}`}
					tid={tid}
					seed={day.seed}
					scene={day.scene}
					day={day.shown.day}
				/>
			) : null}
		</div>
	);
};
