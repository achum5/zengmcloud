import { useEffect, useMemo, useState } from "react";
import { toWorker } from "../../../../util/toWorker.ts";
import type { getTeamDayScene } from "../../../../../worker/util/teamDay.ts";
import type { Authored } from "../authored.ts";
import Court3D from "../Court3D.tsx";
import { loadHead } from "../faces.ts";
import type { Look } from "../figure.ts";
import { logoPicture } from "../logoPicture.ts";
import { bareFace, bareLook } from "../offCourt.ts";
import type { Venue } from "../scene.ts";
import { planeDress, planeLook, stagePlane } from "./planeScene.ts";
import { loadRoom, paintRoomOn, type RoomData } from "./room.ts";

// WHAT THE TEAM IS DOING TODAY, IN 3D, over its pages (see TeamDay.tsx):
// on its plane - the cabin built in Blender, drawn on the graphics card in
// its colors (see room.ts), the men on it in their travel clothes (see
// planeScene.ts). Only on the card: nothing, where it can't be.

type Made = NonNullable<Awaited<ReturnType<typeof getTeamDayScene>>>;

const noop = () => {};
const CABIN_LIGHT = [0.74, 0.67, 0.6] as const;

const TeamDayStage = ({
	tid,
	seed,
	playing,
}: {
	tid: number;
	seed: string;
	playing: boolean;
}) => {
	const [made, setMade] = useState<Made>();
	const [room, setRoom] = useState<RoomData>();
	useEffect(() => {
		let alive = true;
		void (async () => {
			const [got, data] = await Promise.all([
				toWorker("main", "getTeamDayScene", tid).catch(() => null),
				loadRoom("plane"),
			]);
			if (alive && got && data) {
				setMade(got);
				setRoom(data);
			}
		})();
		return () => {
			alive = false;
		};
	}, [tid]);

	const logoURL = made?.team.imgURL ?? made?.team.imgURLSmall;
	const [logo, setLogo] = useState<HTMLCanvasElement>();
	useEffect(() => {
		let alive = true;
		void logoPicture(logoURL, 256).then((c) => {
			if (alive) {
				setLogo(c);
			}
		});
		return () => {
			alive = false;
		};
	}, [logoURL]);

	const look = useMemo(
		() => planeLook(made?.team.colors, logo),
		[made?.team.colors, logo],
	);

	const staged = useMemo(
		() =>
			made && room
				? stagePlane({
						seats: room.room.seats,
						players: made.players,
						team: made.team,
						seed: `${tid}|${seed}`,
					})
				: undefined,
		[made, room, tid, seed],
	);

	const venue = useMemo((): Venue | undefined => {
		if (!room) {
			return undefined;
		}
		return {
			floor: noop,
			items: () => [],
			room: (gl, cam, W, H) => paintRoomOn(gl, cam, room, look, W, H),
			// (The cabin at night: lit low and warm.)
			tint: CABIN_LIGHT,
		};
	}, [room, look]);

	const authored = useMemo((): Authored | undefined => {
		if (!staged || !made || !venue) {
			return undefined;
		}
		const hurt = new Set(made.players.filter((p) => p.hurt).map((p) => p.pid));
		return {
			...staged,
			// (Nothing on their heads they play in - see offCourt.ts.)
			dress: (pid: number, l: Look): Look =>
				planeDress(
					pid,
					`${tid}|${seed}`,
					made.team.colors,
					hurt.has(pid),
					bareLook(l),
				),
			head: (_pid, face, colors) => loadHead(bareFace(face), colors),
			venue,
			// (On the graphics card, as the game is - see authored.ts.)
			gpu: true,
			run: 0,
		};
	}, [staged, made, venue, tid, seed]);

	const boxScore = useMemo(
		() =>
			made && staged
				? {
						gid: -400_000 - tid,
						season: made.season,
						numPeriods: 4,
						finals: false,
						playoffs: false,
						arena: made.arena,
						teams: [
							{
								...made.team,
								players: made.players
									.filter((p) => staged.seated.includes(p.pid))
									.map((p) => ({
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
		[made, staged, tid],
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
				paused={!playing}
				rate={1}
				follower={false}
				onReady={noop}
			/>
		</div>
	);
};

export default TeamDayStage;
