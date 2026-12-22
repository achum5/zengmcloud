import type { PicCanvas } from "./canvases.ts";
import { useEffect, useMemo, useRef, useState } from "react";
import type { HeadlineSceneSpec } from "../../../../common/headlineScene.ts";
import { toWorker } from "../../../util/toWorker.ts";
import type { pressConference } from "../../../../worker/util/pressConference.ts";
import type { Authored } from "./authored.ts";
import Court3D from "./Court3D.tsx";
import { makeDraftFeed } from "./DraftBroadcast.tsx";
import { ASK_AGAIN_MS } from "./draftClock.ts";
import { loadHead } from "./faces.ts";
import { hungDraw, loadHung } from "./gpu/hung.ts";
import { kitArtsFor } from "./kitArt.ts";
import { bareFace } from "./offCourt.ts";
import { logoPicture } from "./logoPicture.ts";
import { PressBroadcast, type PressInfo } from "./PressBroadcast.tsx";
import { pressWear } from "./pressDress.ts";
import {
	chairIndex,
	EXEC_PID,
	EXEC_TITLE,
	groundAt,
	stagePress,
} from "./pressStage.ts";
import {
	type HeldUp,
	heldUpAt,
	PRESS_LIGHT,
	PRESS_STYLE,
	pressItems,
	pressJerseys,
	pressLook,
} from "./pressVenue.ts";
import type { Venue } from "./scene.ts";
import { PRESS_LAMPS } from "./teamDay/roomLamps.ts";
import {
	loadRoom,
	paintRoomOn,
	type RoomData,
	type RoomLook,
} from "./teamDay/room.ts";

// A TEAM'S PRESS CONFERENCE FOR WHO IT GOT (see HeadlineScene.tsx, which
// fetches this only once it is wanted; pressStage.ts for the scene): what it
// is made from asked of the worker, staged, and played by the court - in the
// team's press room, built in Blender and drawn on the graphics card in its
// colors (see pressVenue.ts, teamDay/room.ts), the men in it as the game
// draws its own.

type Made = NonNullable<Awaited<ReturnType<typeof pressConference>>>;

const noop = () => {};
// How long the team's colors are up before the room is shown (ms).
const PRE_ROLL_MS = 1100;
// The longest their heads are waited for (ms).
const HEADS_MOST_MS = 9000;
const EXEC_PIDS = new Set(Object.values(EXEC_PID));

const PressStage = ({
	scene,
	playing,
	onEnd,
	onNone,
}: {
	scene: Extract<HeadlineSceneSpec, { type: "pressConference" }>;
	playing: boolean;
	onEnd?: () => void;
	onNone: () => void;
}) => {
	const { eid, tid } = scene;
	const [made, setMade] = useState<Made>();
	const [room, setRoom] = useState<RoomData>();
	const onNoneRef = useRef(onNone);
	onNoneRef.current = onNone;
	useEffect(() => {
		let alive = true;
		let timer: ReturnType<typeof setTimeout> | undefined;
		// (Asked again a few times before it is given up on - see ClockStage.)
		const ask = async (i: number) => {
			let got: Made | undefined;
			let failed = false;
			let data: RoomData | undefined;
			try {
				const roomP = loadRoom("press");
				got =
					(await toWorker("main", "getPressConference", { eid, tid })) ??
					undefined;
				data = await roomP;
				if (!data) {
					failed = true;
				}
			} catch (error) {
				failed = true;
				console.warn("Press conference", error);
			}
			if (!alive) {
				return;
			}
			if (got && data) {
				setMade(got);
				setRoom(data);
			} else if (failed && i + 1 < ASK_AGAIN_MS.length) {
				timer = setTimeout(
					() => {
						void ask(i + 1);
					},
					ASK_AGAIN_MS[i + 1],
				);
			} else {
				onNoneRef.current();
			}
		};
		void ask(0);
		return () => {
			alive = false;
			clearTimeout(timer);
		};
	}, [eid, tid]);

	// The team's logo, big, for the backdrop.
	const bigLogo = made?.team.imgURL ?? made?.team.imgURLSmall;
	const [logo, setLogo] = useState<PicCanvas>();
	useEffect(() => {
		let alive = true;
		void logoPicture(bigLogo, 256).then((c) => {
			if (alive) {
				setLogo(c);
			}
		});
		return () => {
			alive = false;
		};
	}, [bigLogo]);

	// Over, it plays again from the top the next time it is asked to play.
	const [run, setRun] = useState(0);
	const [preDone, setPreDone] = useState(false);
	const over = useRef(false);
	const onEndRef = useRef(onEnd);
	onEndRef.current = onEnd;
	useEffect(() => {
		if (playing && over.current) {
			over.current = false;
			setRun((n) => n + 1);
			setPreDone(false);
		}
	}, [playing]);
	useEffect(() => {
		if (!made || preDone || !playing) {
			return;
		}
		const timer = setTimeout(() => {
			setPreDone(true);
		}, PRE_ROLL_MS);
		return () => {
			clearTimeout(timer);
		};
	}, [made, preDone, playing]);
	const feed = useMemo(() => makeDraftFeed(), []);

	const staged = useMemo(
		() =>
			made && room
				? stagePress({
						eid: made.eid,
						season: made.season,
						team: made.team,
						kind: made.kind,
						players: made.players,
					})
				: undefined,
		[made, room],
	);

	// Not seen till the heads of the men it is about are in, with depth: each
	// looks the same from the first of it to the last (or till it is plain
	// that they never will be).
	const [dressed, setDressed] = useState(false);
	useEffect(() => {
		if (!made) {
			return;
		}
		const timer = setTimeout(() => {
			setDressed(true);
		}, HEADS_MOST_MS);
		return () => {
			clearTimeout(timer);
		};
	}, [made]);
	const dressing = useMemo((): Pick<
		Authored,
		"dress" | "head" | "leads" | "onHeads"
	> | null => {
		if (!made) {
			return null;
		}
		return {
			leads: (pid) => EXEC_PIDS.has(pid),
			onHeads: () => {
				setTimeout(() => {
					setDressed(true);
				}, 60);
			},
			dress: (who, look) => pressWear(who, made.eid, look),
			head: (_who, face, faceColors, { rank, signal, set }) =>
				loadHead(
					bareFace(face),
					faceColors,
					false,
					false,
					undefined,
					rank,
					signal,
					set,
				),
		};
	}, [made]);

	// Their new jerseys, as the team's own uniform picture has them, if it
	// has one.
	const edition = staged?.take.edition;
	const [jerseys, setJerseys] = useState<Map<number, HeldUp>>();
	useEffect(() => {
		if (!made || !edition) {
			return;
		}
		let alive = true;
		void loadHung();
		void (async () => {
			const skin =
				made.team.jerseySkins?.[edition === "home" ? "home" : "away"];
			const [art] = await kitArtsFor(
				[skin ? [skin] : []],
				async (ids) => await toWorker("main", "getJerseySkins", ids),
			).catch(() => []);
			if (alive) {
				setJerseys(
					pressJerseys(
						made.team,
						{ edition },
						art,
						made.players.slice(0, 4).map((p) => ({
							pid: p.pid,
							lastName: p.lastName,
							number: p.jerseyNumber,
						})),
					),
				);
			}
		})();
		return () => {
			alive = false;
		};
	}, [made, edition]);

	// The room in the team's colors; what of it is set out on the stage at
	// a time (see pressStage.ts hideOf), each kept.
	const look = useMemo(
		() =>
			made && room && staged
				? pressLook({
						room: room.room,
						team: made.team,
						logo,
						take: staged.take,
						names: new Map(
							staged.chairs.map((q) => [
								chairIndex(q.x),
								q.exec
									? EXEC_TITLE[q.exec]
									: (made.players.find((p) => p.pid === q.pid)?.lastName ?? ""),
							]),
						),
					})
				: undefined,
		[made, room, staged, logo],
	);
	const venue = useMemo((): Venue | undefined => {
		if (!made || !staged || !room || !look || !jerseys) {
			return undefined;
		}
		const looks = new Map<number, RoomLook>();
		const lookAt = (t: number) => {
			const hide = staged.seen.hide(t);
			let l = looks.get(hide);
			if (!l) {
				l = { ...look, hide };
				looks.set(hide, l);
			}
			return l;
		};
		return {
			floor: noop,
			items: pressItems(staged.seen),
			ground: groundAt,
			// (The room, and the jerseys held up in it - on the card before the
			// men, whose hands are in front of them.)
			room: (gl, cam, W, H, _floor, t) =>
				paintRoomOn(gl, cam, room, PRESS_STYLE, lookAt(t), W, H) &&
				hungDraw(
					gl,
					cam,
					heldUpAt(jerseys, staged.seen, t),
					PRESS_LIGHT,
					PRESS_LAMPS,
				),
			tint: PRESS_LIGHT,
			lamps: PRESS_LAMPS,
		};
	}, [made, staged, room, look, jerseys]);

	useEffect(() => {
		feed.set({ cover: !(preDone && dressed) });
	}, [feed, preDone, dressed]);
	useEffect(() => {
		feed.set({ run, t: 0, over: false });
	}, [feed, run]);

	const overlay = useMemo(() => {
		if (!made || !staged) {
			return undefined;
		}
		const P = staged.plan;
		const info: PressInfo = {
			team: made.team,
			players: made.players.slice(0, 4).map((p) => ({
				name: p.name,
				pos: p.pos,
				age: p.age,
			})),
			kind: made.kind,
			...(made.from ? { from: made.from } : {}),
			...(made.contract ? { contract: made.contract } : {}),
			// (As they talk: in the pictures his jersey says who he is, and
			// nothing is over it.)
			bars: [[P.talk.t0 + 700, Math.min(P.talk.t1 - 400, P.talk.t0 + 5600)]],
		};
		return <PressBroadcast feed={feed} info={info} />;
	}, [made, staged, feed]);

	const authored = useMemo((): Authored | undefined => {
		if (!staged || !dressing || !venue) {
			return undefined;
		}
		return {
			show: staged.show,
			ms: staged.ms,
			moment: staged.moment,
			aim: staged.aim,
			crew: staged.crew,
			flashes: staged.flashes,
			cast: staged.cast,
			castAt: staged.castAt,
			mood: staged.mood,
			seats: staged.seats,
			house: staged.house,
			...dressing,
			venue,
			// (On the graphics card, as the game is - see authored.ts.)
			gpu: true,
			overlay,
			onTick: (t: number) => {
				feed.set({ t });
			},
			run,
			onEnd: () => {
				over.current = true;
				feed.set({ over: true });
				onEndRef.current?.();
			},
		};
	}, [staged, dressing, venue, overlay, feed, run]);

	const boxScore = useMemo(
		() =>
			made
				? {
						// (Its own building each time, the same for the same one.)
						gid: -(1_000_000 + made.eid * 100 + made.team.tid),
						season: made.season,
						numPeriods: 4,
						finals: false,
						playoffs: false,
						arena: made.arena,
						teams: [
							{
								...made.team,
								players: made.players.slice(0, 4).map((p) => ({
									pid: p.pid,
									name: p.name,
									pos: p.pos,
									jerseyNumber: p.jerseyNumber,
								})),
							},
							undefined,
						],
					}
				: undefined,
		[made],
	);

	if (!authored || !boxScore) {
		return null;
	}
	return (
		<div style={{ marginBottom: "-1rem" }}>
			<Court3D
				preview
				authored={authored}
				events={undefined}
				cursor={0}
				boxScore={boxScore}
				caption={null}
				paused={!playing || !dressed || !preDone}
				rate={1}
				follower={false}
				onReady={noop}
			/>
		</div>
	);
};

export default PressStage;
