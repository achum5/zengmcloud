import { errandsOn } from "./crew.ts";
import { printedOn } from "./follow.ts";
import { mergeCourt, type Staged } from "./parts.ts";
import { partIn } from "./putBy.ts";
import { flightsOn } from "./sound/crowd.ts";
import { leftIn, strideAhead, type StridesAhead } from "./stageCourt.ts";
import type { PartsSaid } from "./threadParts.ts";

// THE COURT'S SIDE: `more`, the game so far there.
export const partsHearer = (more: (sofar: Staged) => void) => {
	let sofar: Staged | undefined;
	let left: StridesAhead[] = [];
	return (m: PartsSaid) => {
		if (m.again) {
			sofar = undefined;
			left = [];
		}
		const into = left;
		m.parts.forEach((part, k) => {
			const was = sofar;
			sofar = was ? mergeCourt(was, part) : part;
			if (was) {
				printedOn(sofar, was);
				const at = part.from ?? was.end;
				errandsOn(sofar, was, at);
				flightsOn(sofar, was, at);
			}
			const more = m.left.includes(k);
			const whole = partIn(sofar, was, part, !more);
			if (more) {
				strideAhead(() => into, part, whole);
			}
		});
		if (sofar) {
			sofar.staging = m.staging;
			leftIn(sofar, left);
			more(sofar);
		}
	};
};
