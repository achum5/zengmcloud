import { useEffect, useMemo, useState } from "react";
import {
	draftHall,
	paintBeams,
	pictureScale,
	type HallDrawn,
} from "./draftHall.ts";
import {
	boardLogos,
	loadPeople,
	paintGuests,
	paintHall,
	type DraftHallInfo,
	type HallPictures,
} from "./draftPictures.ts";
import type { DraftRoom } from "./draftStage.ts";
import { letGoOf } from "./letGo.ts";
import { logoPicture } from "./logoPicture.ts";
import type { Venue } from "./scene.ts";
import { loadRoom, type RoomData } from "./teamDay/room.ts";

// The hall itself, asked for as a scene in it is (see HeadlineStage.tsx,
// ClockStage.tsx).
export const loadHall = () => loadRoom("draft");

export type HallFor = Omit<DraftHallInfo, "logo" | "logos"> & {
	team: DraftHallInfo["team"] & { imgURL?: string; imgURLSmall?: string };
};

// A logo from somewhere slow: the pictures painted without it after this
// long, and again once it is in.
const LOGOS_MS = 1500;

// THE DRAFT'S HALL FOR WHOEVER IS PICKING (see draftHall.ts), as a scene in
// it is up: its pictures painted once what goes in them is in - the team's
// logo, the board's, the people.
export const useDraftHall = (
	data: RoomData | undefined,
	info: HallFor | undefined,
	room: DraftRoom | undefined,
): Venue | undefined => {
	const [painted, setPainted] = useState<{
		info: HallFor;
		pictures: HallPictures;
		guests?: HallDrawn["guests"];
	}>();
	useEffect(() => {
		if (!data || !info) {
			return;
		}
		let alive = true;
		let logo: DraftHallInfo["logo"];
		let logos: DraftHallInfo["logos"];
		const peopleIn = loadPeople();
		const logosIn = Promise.all([
			logoPicture(info.team.imgURL ?? info.team.imgURLSmall, 360).then((c) => {
				logo = c;
			}),
			boardLogos(info.board).then((m) => {
				logos = m;
			}),
		]);
		const paint = async () => {
			const people = await peopleIn;
			if (!alive) {
				return;
			}
			setPainted({
				info,
				pictures: paintHall(
					{ ...info, ...(logo ? { logo } : {}), ...(logos ? { logos } : {}) },
					data.room,
					people,
					pictureScale(),
				),
				...(people ? { guests: paintGuests(people) } : {}),
			});
		};
		void (async () => {
			let late: ReturnType<typeof setTimeout> | undefined;
			const slow = await Promise.race([
				logosIn.then(() => false),
				new Promise<boolean>((resolve) => {
					late = setTimeout(() => {
						resolve(true);
					}, LOGOS_MS);
				}),
			]);
			clearTimeout(late);
			await paint();
			if (slow) {
				await logosIn;
				await paint();
			}
			const people = await peopleIn;
			if (people) {
				letGoOf(people);
			}
		})();
		return () => {
			alive = false;
		};
	}, [data, info]);

	const colors = info?.team.colors;
	const beams = useMemo(
		() => (colors ? paintBeams(colors) : undefined),
		[colors],
	);
	return useMemo(() => {
		if (!data || !info || !room || !beams) {
			return undefined;
		}
		const now = painted?.info === info ? painted : undefined;
		return draftHall(
			data,
			info.team.colors,
			now?.pictures,
			{ beams, ...(now?.guests ? { guests: now.guests } : {}) },
			room,
			String(info.season),
		);
	}, [data, info, room, beams, painted]);
};
