import { useSyncExternalStore } from "react";

// THE BUILDING THE GAME ON IS IN, as the court says it (see wall.ts
// CourtSays) - it may be drawing on a thread of its own, everything it has
// loaded there with it: for the page's chart of the building's seats (see
// SeatPicker.tsx). `key`: which (see bowlData.ts loadBowl; none, the made-up
// one). Undefined: in none - a room, or stands not drawn on the card.
export type Building = { key: string | undefined };

let on: Building | undefined;
const heard = new Set<() => void>();
export const setBuildingOn = (building: Building | undefined) => {
	on = building;
	for (const f of heard) {
		f();
	}
};
export const useBuildingOn = () =>
	useSyncExternalStore(
		(f) => {
			heard.add(f);
			return () => {
				heard.delete(f);
			};
		},
		() => on,
	);
