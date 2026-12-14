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
import { bareFace } from "./offCourt.ts";
import type { Look } from "./figure.ts";
import { logoPicture } from "./logoPicture.ts";
import { PressBroadcast, type PressInfo } from "./PressBroadcast.tsx";
import { pressWear } from "./pressDress.ts";
import { groundAt, stagePress } from "./pressStage.ts";
import {
	PRESS_LIGHT,
	PRESS_STYLE,
	pressItems,
	pressJerseys,
	pressLook,
} from "./pressVenue.ts";
import type { Venue } from "./scene.ts";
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
				? stagePress(
						{
							eid: made.eid,
							season: made.season,
							team: made.team,
							players: made.players,
						},
						undefined,
						room.room,
					)
				: undefined,
		[made, room],
	);

	// Not seen till their heads are drawn (or till it is plain that they
	// never will be).
	const [dressed, setDressed] = useState(false);
	useEffect(() => {
		if (!made) {
			return;
		}
		const timer = setTimeout(() => {
			setDressed(true);
		}, 6000);
		return () => {
			clearTimeout(timer);
		};
	}, [made]);
	const dressing = useMemo(() => {
		if (!made) {
			return undefined;
		}
		const want = new Set(made.players.slice(0, 4).map((p) => p.pid));
		const done = new Set<number>();
		let cast = false;
		const check = () => {
			if (cast && [...want].every((p) => done.has(p))) {
				setTimeout(() => {
					setDressed(true);
				}, 60);
			}
		};
		return {
			onCast: () => {
				cast = true;
				check();
			},
			dress: (who: number, look: Look): Look => pressWear(who, made.eid, look),
			head: async (
				who: number,
				face: Parameters<typeof loadHead>[0],
				faceColors: [string, string, string] | undefined,
			) => {
				const head = await loadHead(bareFace(face), faceColors);
				done.add(who);
				check();
				return head;
			},
		};
	}, [made]);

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
					})
				: undefined,
		[made, room, staged, logo],
	);
	const venue = useMemo((): Venue | undefined => {
		if (!made || !staged || !room || !look) {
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
		const jerseys = pressJerseys(
			made.team,
			staged.take,
			made.players.map((p) => ({
				pid: p.pid,
				lastName: p.lastName,
				number: p.jerseyNumber,
			})),
		);
		return {
			floor: noop,
			items: pressItems(jerseys, staged.seen),
			ground: groundAt,
			room: (gl, cam, W, H, _floor, t) =>
				paintRoomOn(gl, cam, room, PRESS_STYLE, lookAt(t), W, H),
			tint: PRESS_LIGHT,
		};
	}, [made, staged, room, look]);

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
		const first = P.talk.t0 === 0 ? P.talk : P.photo;
		const second = P.talk.t0 === 0 ? P.photo : P.talk;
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
			bars: [
				[700, Math.min(first.t1 - 400, 5600)],
				[second.t0 + 900, Math.min(second.t1 - 600, second.t0 + 4800)],
			],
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
