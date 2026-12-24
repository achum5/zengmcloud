import { useEffect, useState } from "react";
import { roomNow } from "../../common/roomClock.ts";
import { useLocal } from "../util/local.ts";

// The league's clock (common/roomClock.ts), every second while there's
// something on the page that counts by it.
export const useRoomNow = (counting: boolean) => {
	const { mpClockOffset } = useLocal(["mpClockOffset"]);
	const [now, setNow] = useState(() => roomNow());
	useEffect(() => {
		setNow(roomNow());
		if (counting) {
			const id = setInterval(() => setNow(roomNow()), 1000);
			return () => {
				clearInterval(id);
			};
		}
	}, [counting, mpClockOffset]);
	return now;
};
