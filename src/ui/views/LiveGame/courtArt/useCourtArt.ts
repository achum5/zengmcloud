import { useEffect, useState } from "react";
import {
	type CourtLettering,
	DRAWN_LETTERING,
} from "../../../../common/courtArt.ts";
import type { CourtStyle } from "../../../../common/types.ts";

// A FLOOR'S ART (see index.tsx), for a floor that has any: a chunk of its
// own - most real teams' floors are a picture, with no need of it.

type Kit = typeof import("./index.tsx");
let kit: Kit | undefined;
let coming: Promise<void> | undefined;

export const hasDrawnLetters = (lettering: string | undefined) =>
	DRAWN_LETTERING.includes(
		lettering as Exclude<CourtLettering, "block" | "serif" | "italic">,
	);
export const needsCourtArt = (court: CourtStyle | undefined): boolean =>
	!!court && ((court.art?.length ?? 0) > 0 || hasDrawnLetters(court.lettering));

// The art kit once it is in; undefined till then; false if this court has no
// need of it (or it could not be had: the floor drawn without).
export const useCourtArt = (
	court: CourtStyle | undefined,
): Kit | false | undefined => {
	const need = needsCourtArt(court);
	const [failed, setFailed] = useState(false);
	const [, seen] = useState(0);
	useEffect(() => {
		if (!need || kit) {
			return;
		}
		let alive = true;
		coming ??= import("./index.tsx").then((got) => {
			kit = got;
		});
		coming.then(
			() => {
				if (alive) {
					seen((n) => n + 1);
				}
			},
			() => {
				coming = undefined;
				if (alive) {
					setFailed(true);
				}
			},
		);
		return () => {
			alive = false;
		};
	}, [need]);
	return need ? (kit ?? (failed ? false : undefined)) : false;
};
