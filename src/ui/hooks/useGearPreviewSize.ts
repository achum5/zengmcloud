import { useEffect, useState } from "react";

// The gear preview's size (see LiveGame/court3d/GearPreview.tsx): on a
// phone as it always was, beside the gear's rows; on a wider screen, with
// room to spare, half as big again - more of the screen's pixels to him.
const WIDE = "(min-width: 768px)";
const SMALL = { width: 180, height: 270 };
const BIG = { width: 270, height: 405 };
const wide = () =>
	typeof window !== "undefined" && window.matchMedia?.(WIDE).matches === true;

export const useGearPreviewSize = () => {
	const [big, setBig] = useState(wide);
	useEffect(() => {
		const mq = window.matchMedia?.(WIDE);
		if (!mq) {
			return;
		}
		const changed = () => {
			setBig(mq.matches);
		};
		changed();
		mq.addEventListener("change", changed);
		return () => {
			mq.removeEventListener("change", changed);
		};
	}, []);
	return big ? BIG : SMALL;
};
