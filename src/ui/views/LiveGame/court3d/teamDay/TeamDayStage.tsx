import type { PicCanvas } from "../canvases.ts";
import type { FaceConfig } from "facesjs";
import { useEffect, useMemo, useState } from "react";
import {
	moodOf,
	type TeamDay as TeamDayOf,
} from "../../../../../common/teamDay.ts";
import { toWorker } from "../../../../util/toWorker.ts";
import type { getTeamDayScene } from "../../../../../worker/util/teamDay.ts";
import type { Authored } from "../authored.ts";
import Court3D from "../Court3D.tsx";
import { type HeadSet, loadHead } from "../faces.ts";
import { LOOK } from "../gpu/look.ts";
import { castInTeamCloth, inTeamCloth } from "../realCloth.ts";
import type { Look } from "../figure.ts";
import { menAhead } from "../gpu/men.ts";
import { logoPicture } from "../logoPicture.ts";
import { loadMesh } from "../meshBody.ts";
import { bareFace, bareLook } from "../offCourt.ts";
import { dayMood, hurtMood } from "../mood.ts";
import type { Venue } from "../scene.ts";
import { loadTeamUniform, type TeamUniform } from "../teamUniform.ts";
import {
	GYM_STYLE,
	gymDayOf,
	gymDress,
	gymLook,
	practiceCourt,
	stageGym,
} from "./gymScene.ts";
import {
	LOCKER_STYLE,
	lockerDress,
	lockerLook,
	postgameDress,
	OLD_LOCKER_STYLE,
	oldLockerDress,
	stageLocker,
	VISITORS_STYLE,
} from "./lockerScene.ts";
import {
	BUS_STYLE,
	busDress,
	busLook,
	busSeatsOf,
	stageBus,
} from "./busScene.ts";
import {
	HOTEL_STYLE,
	hotelDress,
	hotelLook,
	stageHotel,
} from "./hotelScene.ts";
import {
	cardSideOf,
	PLANE_STYLE,
	PLANE_DAY_STYLE,
	planeByDay,
	planeDress,
	planeLook,
	seatsOf,
	stagePlane,
	tablesHidden,
} from "./planeScene.ts";
import { lampsIn } from "./roomLamps.ts";
import {
	loadRoom,
	paintRoomOn,
	type Room,
	type RoomData,
	type RoomLook,
	type RoomStyle,
} from "./room.ts";
import type { Staged } from "./stageKit.ts";
import { paintWaterOn, type PoolRoom } from "./water.ts";
import {
	PODIUM_STYLE,
	podiumDress,
	podiumLook,
	stagePodium,
} from "./podiumScene.ts";
import type { SceneId } from "./scenes.ts";
import {
	hostOf,
	hostTeam,
	ROAD_GYM_STYLE,
	roadGymLook,
} from "./roadGymScene.ts";
import { practiceDress, stageShootaround } from "./shootaroundScene.ts";
import {
	stageTraining,
	TRAINING_STYLE,
	trainingLook,
	TUB_ROOM,
	tubDress,
} from "./trainingScene.ts";
import {
	stageWarRoom,
	WAR_NIGHT_STYLE,
	WAR_STYLE,
	warDayOf,
	warLook,
	warNight,
} from "./warRoomScene.ts";

// WHAT THE TEAM IS DOING TODAY, IN 3D, over its pages (see TeamDay.tsx): in
// a room of its own built in Blender - its plane's cabin, its locker room -
// drawn on the graphics card in its colors (see room.ts), the men in it as
// the day has them (each scene's own: planeScene.ts ...) - or on a court:
// the arena's floor, or its own gym's. Only on the card: nothing, where it
// can't be.

type Made = NonNullable<Awaited<ReturnType<typeof getTeamDayScene>>>;

// A SCENE: its room and what the room is made of, the light on the men in
// it, the room in the team's colors - or no room: the arena's own floor, as
// the game draws it, nobody in its seats; who is where doing what, and what
// each man wears.
type RoomParts = {
	name: string;
	style: RoomStyle;
	tint: readonly [number, number, number];
	// (Or the day's own.)
	tintOf?: (day: TeamDayOf) => readonly [number, number, number] | undefined;
	styleOf?: (day: TeamDayOf) => RoomStyle | undefined;
	// (Its lamps by night, where it has a night: see roomLamps.ts.)
	night?: (day: TeamDayOf) => boolean;
	// What shows in the water of its tubs, if it has any (see water.ts).
	water?: PoolRoom;
	// The team's uniform is worn in it, and hangs in it: it is put on the
	// page with that in (see teamUniform.ts) - at home or on the road, as the
	// day has them.
	uniform?: true;
	look: (a: {
		room: Room;
		made: Made;
		uniform?: TeamUniform;
		logo: PicCanvas | undefined;
		day: TeamDayOf;
		seed: string;
	}) => RoomLook;
};
type SceneParts = {
	room?: RoomParts;
	stage: (a: {
		room: Room | undefined;
		made: Made;
		seed: string;
		day: TeamDayOf;
	}) => Staged;
	// What is up on its boards, fetched with the team (see warRoomScene.ts).
	war?: true;
	// On the court: what they play in on their heads left on (off it,
	// nothing - see offCourt.ts). With a room, the court laid in it and the
	// game's baskets stood on it (see scene.ts Venue.court).
	court?: true;
	// (Not its own court and baskets: whose they are - see roadGymScene.ts.)
	hostOf?: (a: {
		made: Made;
		day: TeamDayOf;
	}) => Pick<Made["team"], "name" | "colors"> & { court: object };
	dress: (a: {
		pid: number;
		seed: string;
		made: Made;
		hurt: boolean;
		look: Look;
		day: TeamDayOf;
	}) => Look;
};
const SCENES: Record<SceneId, SceneParts> = {
	plane: {
		room: {
			name: "plane",
			style: PLANE_STYLE,
			// (The cabin's lights all on: bright, a little warm.)
			tint: [1, 0.96, 0.9],
			styleOf: (day) =>
				planeByDay(day.game?.gid) ? PLANE_DAY_STYLE : undefined,
			night: (day) => !planeByDay(day.game?.gid),
			look: ({ made, logo, day, seed }) =>
				planeLook(
					made.team.colors,
					logo,
					tablesHidden(cardSideOf(seed), day.last?.won === true),
				),
		},
		stage: ({ room, made, seed, day }) =>
			stagePlane({
				seats: seatsOf(room!),
				players: made.players,
				team: made.team,
				seed,
				mood: moodOf(day.last),
				walls: room,
			}),
		dress: ({ pid, seed, made, hurt, look }) =>
			planeDress(pid, seed, made.team.colors, hurt, look),
	},
	bus: {
		room: {
			name: "bus",
			style: BUS_STYLE,
			// (The day through big tinted windows: bright, a little cool.)
			tint: [0.98, 1, 1.03],
			look: ({ room, made }) => busLook(room, made.team.colors),
		},
		stage: ({ room, made, seed }) =>
			stageBus({
				seats: busSeatsOf(room!),
				walls: room,
				players: made.players,
				team: made.team,
				seed,
			}),
		dress: ({ pid, seed, made, hurt, look }) =>
			busDress(pid, seed, made.team.colors, hurt, look),
	},
	// The night it gets in (see scenes.ts): its hotel's lobby.
	hotel: {
		room: {
			name: "hotel",
			style: HOTEL_STYLE,
			// (Chandeliers and sconces, warm.)
			tint: [1, 0.93, 0.84],
			look: ({ made }) => hotelLook(made.team.colors),
		},
		stage: ({ room, made, seed }) =>
			stageHotel({
				room: room!,
				players: made.players,
				team: made.team,
				seed,
			}),
		dress: ({ pid, seed, made, hurt, look }) =>
			hotelDress(pid, seed, made.team.colors, hurt, look),
	},
	locker: {
		room: {
			name: "locker",
			uniform: true,
			style: LOCKER_STYLE,
			// (Bright, a little warm.)
			tint: [1, 0.96, 0.9],
			look: ({ room, made, uniform, logo, seed, day }) =>
				lockerLook({
					room,
					team: made.team,
					uniform: uniform!,
					players: made.players,
					logo,
					home: true,
					after: day.kind === "postgame" || offDay(day),
					seed,
				}),
		},
		stage: ({ room, made, seed, day }) =>
			stageLocker({
				room: room!,
				players: made.players,
				team: made.team,
				seed,
				...afterOf(day),
			}),
		dress: ({ pid, seed, made, hurt, look, day }) =>
			(day.kind === "postgame" ? postgameDress : lockerDress)(
				pid,
				seed,
				made.team,
				hurt,
				look,
			),
	},
	visitors: {
		room: {
			name: "visitors",
			uniform: true,
			style: VISITORS_STYLE,
			// (Under fluorescent panels: flat and a little cool.)
			tint: [0.96, 0.98, 1],
			look: ({ room, made, uniform, logo, seed, day }) =>
				lockerLook({
					room,
					team: made.team,
					uniform: uniform!,
					players: made.players,
					logo,
					home: false,
					after: day.kind === "postgame",
					seed,
				}),
		},
		stage: ({ room, made, seed, day }) =>
			stageLocker({
				room: room!,
				players: made.players,
				team: made.team,
				seed,
				...afterOf(day),
			}),
		dress: ({ pid, seed, made, hurt, look, day }) =>
			(day.kind === "postgame" ? postgameDress : lockerDress)(
				pid,
				seed,
				made.team,
				hurt,
				look,
			),
	},
	// Before 1980, home or away (see scenes.ts).
	oldLocker: {
		room: {
			name: "locker-old",
			uniform: true,
			style: OLD_LOCKER_STYLE,
			// (Under its globes: warm.)
			tint: [1, 0.94, 0.86],
			look: ({ room, made, uniform, logo, day, seed }) =>
				lockerLook({
					room,
					team: made.team,
					uniform: uniform!,
					players: made.players,
					logo,
					home: !day.game || day.game.homeTid === day.tid,
					old: true,
					seed,
				}),
		},
		stage: ({ room, made, seed, day }) =>
			stageLocker({
				room: room!,
				players: made.players,
				team: made.team,
				seed,
				old: true,
				...afterOf(day),
			}),
		dress: ({ pid, seed, hurt, look }) => oldLockerDress(pid, seed, hurt, look),
	},
	gym: {
		room: {
			name: "gym",
			style: GYM_STYLE,
			// (Rows of white lamps and daylight: as it is. Its lamps off:
			// what comes in at the windows, dim and a little cold.)
			tint: [1, 1, 1],
			tintOf: (day) =>
				gymDayOf(day.kind) === "empty" ? [0.4, 0.43, 0.48] : undefined,
			look: ({ room, made, logo, day, seed }) =>
				gymLook({
					room,
					team: made.team,
					logo,
					titles: made.titles,
					day: gymDayOf(day.kind),
					seed,
				}),
		},
		court: true,
		stage: ({ room, made, seed, day }) =>
			stageGym({
				room: room!,
				players: made.players,
				team: made.team,
				day: gymDayOf(day.kind),
				seed,
			}),
		dress: ({ pid, seed, made, hurt, look }) =>
			gymDress(pid, seed, made.team, hurt, look),
	},
	// On the road, a college's (see scenes.ts): practice as at home.
	roadGym: {
		room: {
			name: "roadgym",
			style: ROAD_GYM_STYLE,
			// (Rows of white panels, no daylight: as it is.)
			tint: [1, 1, 1],
			look: ({ room, made, day, seed }) =>
				roadGymLook({
					room,
					host: hostOf(day.city ?? made.vs?.team.region, made.team.colors),
					colors: made.team.colors,
					seed,
				}),
		},
		court: true,
		hostOf: ({ made, day }) =>
			hostTeam(hostOf(day.city ?? made.vs?.team.region, made.team.colors)),
		stage: ({ room, made, seed }) =>
			stageGym({
				room: room!,
				players: made.players,
				team: made.team,
				day: "practice",
				seed,
			}),
		dress: ({ pid, seed, made, hurt, look }) =>
			gymDress(pid, seed, made.team, hurt, look),
	},
	// A day off (see scenes.ts): its training room.
	training: {
		room: {
			name: "training",
			style: TRAINING_STYLE,
			// (Under fluorescent panels: flat, a little cool.)
			tint: [0.97, 0.99, 1],
			water: TUB_ROOM,
			look: ({ room, made, logo }) =>
				trainingLook({ room, team: made.team, logo }),
		},
		stage: ({ room, made, seed }) =>
			stageTraining({
				room: room!,
				players: made.players,
				team: made.team,
				seed,
			}),
		dress: ({ pid, seed, made, hurt, look }) =>
			gymDress(pid, seed, made.team, hurt, look),
	},
	warRoom: {
		room: {
			name: "warroom",
			style: WAR_STYLE,
			styleOf: (day) =>
				warNight(warDayOf(day.kind)) ? WAR_NIGHT_STYLE : undefined,
			night: (day) => warNight(warDayOf(day.kind)),
			// (Office light: flat, a little cool by day; after dark, the
			// room's own lamps alone, warmer.)
			tint: [0.97, 0.98, 1],
			tintOf: (day) =>
				warNight(warDayOf(day.kind)) ? [1, 0.95, 0.88] : undefined,
			look: ({ room, made, logo, day, seed }) =>
				warLook({
					room,
					team: made.team,
					players: made.players,
					boards: made.war,
					logo,
					day: warDayOf(day.kind),
					season: made.season,
					seed,
				}),
		},
		war: true,
		stage: ({ room, made, seed, day }) =>
			stageWarRoom({
				room: room!,
				team: made.team,
				day: warDayOf(day.kind),
				seed,
			}),
		dress: ({ look }) => look,
	},
	podium: {
		room: {
			name: "podium",
			style: PODIUM_STYLE,
			// (Under the stage's lights: bright, a little warm.)
			tint: [1, 0.97, 0.93],
			look: ({ room, made, logo }) =>
				podiumLook({ room, team: made.team, logo }),
		},
		stage: ({ room, made, seed, day }) =>
			stagePodium({
				room: room!,
				feels: dayMood(day),
				players: made.players,
				team: made.team,
				season: made.season,
				seed,
			}),
		dress: ({ pid, seed, made, look }) =>
			podiumDress(pid, seed, made.team.colors, look),
	},
	shootaround: {
		court: true,
		stage: ({ made, seed }) =>
			stageShootaround({ players: made.players, team: made.team, seed }),
		dress: ({ pid, seed, made, look }) =>
			practiceDress(pid, seed, made.team, look),
	},
};

// (After its game - see lockerScene.ts: how they are by how it went. A day
// off, in hanging out - see scenes.ts.)
const offDay = (day: TeamDayOf) =>
	day.kind === "recovery" || day.kind === "allStarBreak";
const afterOf = (day: TeamDayOf) =>
	day.kind === "postgame"
		? { after: { mood: moodOf(day.last) } }
		: offDay(day)
			? { dayOff: true }
			: {};

const noop = () => {};

// WHAT IT IS MADE OF, fetched and made ahead - a little at a time, in the
// page's spare moments (`idle`: see TeamDay.tsx) - before it is put on the
// page: its men's bodies, its room.
export const readyAhead = async (
	scene: SceneId,
	idle: () => Promise<() => number>,
) => {
	await loadMesh();
	await idle();
	const room = SCENES[scene].room;
	if (room) {
		await loadRoom(room.name);
		await idle();
	}
	// (Each of his steps in a spare moment of the page's: menAhead hands
	// over the work and is called back with it, not handed a wait.)
	await menAhead((work) => {
		void idle().then(work);
	});
};

const TeamDayStage = ({
	tid,
	seed,
	scene,
	day,
	playing,
	held,
	onShown,
}: {
	tid: number;
	seed: string;
	scene: SceneId;
	day: TeamDayOf;
	playing: boolean;
	// (Not a frame drawn for now: the page round it busy.)
	held: boolean;
	// Its picture up the first time (see Court3D onShown).
	onShown?: () => void;
}) => {
	const parts = SCENES[scene];
	// Who it plays that day, and whose building that is in.
	const vs = day.game
		? day.game.homeTid === tid
			? day.game.awayTid
			: day.game.homeTid
		: undefined;
	const atHome = !day.game || day.game.homeTid === tid;
	// The team and its room as fetched for this team, this scene and this
	// opponent - and only for them: on to another day (the plane's cabin
	// yesterday, the locker room today) or another team, nothing till what
	// that is made of is in (never the locker room staged in the cabin).
	const want = `${tid}|${scene}|${vs ?? ""}|${atHome}`;
	const [got, setGot] = useState<{
		want: string;
		made: Made;
		room: RoomData | undefined;
		uniform: TeamUniform | undefined;
	}>();
	useEffect(() => {
		let alive = true;
		void (async () => {
			const [made, data] = await Promise.all([
				toWorker("main", "getTeamDayScene", {
					tid,
					...(vs === undefined ? {} : { vs }),
					...(parts.war ? { war: true } : {}),
				}).catch(() => null),
				parts.room ? loadRoom(parts.room.name) : undefined,
			]);
			if (!alive || !made || (parts.room && !data)) {
				return;
			}
			const uniform = parts.room?.uniform
				? await loadTeamUniform(
						made.team,
						atHome ? "home" : "road",
						async (ids) => await toWorker("main", "getJerseySkins", ids),
					)
				: undefined;
			if (alive) {
				setGot({ want, made, room: data ?? undefined, uniform });
			}
		})();
		return () => {
			alive = false;
		};
	}, [want, tid, parts, vs, atHome]);
	const made = got?.want === want ? got.made : undefined;
	const room = got?.want === want ? got.room : undefined;
	const uniform = got?.want === want ? got.uniform : undefined;

	// (Its logo: this team's.)
	const logoURL = made?.team.imgURL ?? made?.team.imgURLSmall;
	const [logoOf, setLogo] = useState<{
		url: string | undefined;
		logo: PicCanvas | undefined;
	}>();
	useEffect(() => {
		if (!logoURL) {
			return;
		}
		let alive = true;
		void logoPicture(logoURL, 256).then((c) => {
			if (alive) {
				setLogo({ url: logoURL, logo: c });
			}
		});
		return () => {
			alive = false;
		};
	}, [logoURL]);
	const logo = logoURL && logoOf?.url === logoURL ? logoOf.logo : undefined;

	const look = useMemo(
		() =>
			made && room && parts.room
				? parts.room.look({
						room: room.room,
						made,
						uniform,
						logo,
						day,
						seed: `${tid}|${seed}`,
					})
				: undefined,
		[parts, made, room, uniform, logo, day, tid, seed],
	);

	const staged = useMemo(() => {
		if (!made || (parts.room && !room)) {
			return undefined;
		}
		const its = parts.stage({
			room: room?.room,
			made,
			seed: `${tid}|${seed}`,
			day,
		});
		return its.cast ? { ...its, cast: castInTeamCloth(its.cast) } : its;
	}, [parts, made, room, tid, seed, day]);

	const venue = useMemo((): Venue | undefined => {
		const its = parts.room;
		if (!room || !look || !its) {
			return undefined;
		}
		const style = its.styleOf?.(day) ?? its.style;
		const water = its.water && staged?.water;
		return {
			floor: noop,
			items: () => [],
			...(parts.court
				? {
						// (Its floor, the court on it; then, over what is laid
						// on that, the rest of it.)
						court: true as const,
						shine: 1.8,
						room: (gl, cam, W, H, floor) =>
							paintRoomOn(gl, cam, room, style, look, W, H, { floor }),
						roomOver: (gl, cam, W, H) => {
							paintRoomOn(gl, cam, room, style, look, W, H, "rest");
						},
					}
				: {
						room: (gl, cam, W, H, _floor, t) =>
							paintRoomOn(gl, cam, room, style, look, W, H, undefined, t),
					}),
			...(water && its.water
				? {
						through: (gl, cam, W, H, t) => {
							paintWaterOn(gl, cam, water, its.water!, t, W, H);
						},
					}
				: {}),
			tint: its.tintOf?.(day) ?? its.tint,
			lamps: lampsIn(scene, its.night?.(day) ?? false),
		};
	}, [parts, scene, room, look, day, staged]);

	const authored = useMemo((): Authored | undefined => {
		if (!staged || !made || (parts.room && !venue)) {
			return undefined;
		}
		const hurt = new Set(made.players.filter((p) => p.hurt).map((p) => p.pid));
		const court = !!parts.court;
		const crowd = new Set(
			staged.cast?.filter((m) => m.extra).map((m) => m.pid),
		);
		// (How the team feels that day.)
		const theirs = dayMood(day);
		const hurts = hurtMood(theirs);
		return {
			...staged,
			mood: (pid) =>
				staged.strangers?.(pid) ? undefined : hurt.has(pid) ? hurts : theirs,
			// (Nothing on their heads they play in, off the court - see
			// offCourt.ts.)
			dress: (pid: number, l: Look): Look => {
				const worn = parts.dress({
					pid,
					seed: `${tid}|${seed}`,
					made,
					hurt: hurt.has(pid),
					look: court ? l : bareLook(l),
					day,
				});
				return staged.bare?.includes(pid) ? tubDress(worn) : inTeamCloth(worn);
			},
			...(court
				? {}
				: {
						head: (
							_pid: number,
							face: FaceConfig | undefined,
							colors: [string, string, string] | undefined,
							how: { rank: number; signal: AbortSignal; set: HeadSet },
						) =>
							loadHead(
								bareFace(face),
								colors,
								false,
								false,
								LOOK.head3d,
								how.rank,
								how.signal,
								how.set,
							),
					}),
			// (Everybody but a crowd in it.)
			leads: (pid) => !crowd.has(pid),
			headsFirst: true,
			...(venue ? { venue } : {}),
			// (On the graphics card, as the game is - see authored.ts.)
			gpu: true,
			run: 0,
		};
	}, [parts, staged, made, venue, tid, seed, day]);

	const boxScore = useMemo(() => {
		if (!made || !staged) {
			return undefined;
		}
		const mine = {
			...made.team,
			players: made.players
				.filter((p) => staged.seated.includes(p.pid))
				.map((p) => ({
					pid: p.pid,
					name: p.name,
					pos: p.pos,
					jerseyNumber: p.jerseyNumber,
				})),
		};
		const box = {
			season: made.season,
			numPeriods: 4,
			finals: false,
			playoffs: false,
		};
		if (parts.room) {
			// (Somebody else's floor: theirs, and their baskets - none of its
			// own building's.)
			const host = parts.hostOf?.({ made, day });
			// (A college's gym on the road: a college floor. At home, the
			// team's own court. See gymScene.ts practiceCourt.)
			const floor = host && {
				collegeFloor: true,
				court: practiceCourt(host.court, host.colors),
			};
			// (In the visitors' room: the road team, in all it plays in on the
			// road - the court dresses each side of a game so - the room's
			// staff the same team's. A game of its own: its uniforms are looked
			// up once a game.)
			const road = !!parts.room.uniform && !atHome;
			// (On somebody else's floor: the host its home side, nobody of its
			// own there, the team its visitors - as on a floor, below. Never one
			// team made of the two: its men would be in the host's name.)
			return {
				...box,
				gid: -400_000 - tid - (road ? 50_000 : host ? 25_000 : 0),
				arena: host ? undefined : made.arena,
				teams: road
					? [{ ...made.team, jerseySkins: undefined, players: [] }, mine]
					: host
						? [{ ...host, players: [], ...floor }, mine]
						: [mine, undefined],
			};
		}
		// On a floor: the building of the team whose it is that day (on the
		// road, theirs), nobody in its seats - and both teams' names up on its
		// board, the game still to come. (A game of its own, apart from a
		// room's: the building is made up once a game.)
		const them = made.vs ? { ...made.vs.team, players: [] } : undefined;
		const away = !atHome && made.vs !== undefined;
		return {
			...box,
			gid: -500_000 - tid - (away ? 100_000 : 0),
			arena: away ? made.vs!.arena : made.arena,
			att: 0,
			teams: away ? [them, mine] : [mine, them],
		};
	}, [parts, made, staged, tid, atHome, day]);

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
				paused={!playing}
				held={held}
				noCardWait
				onShown={onShown}
				rate={1}
				follower={false}
				onReady={noop}
			/>
		</div>
	);
};

export default TeamDayStage;
