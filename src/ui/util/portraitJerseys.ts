import {
	createContext,
	useContext,
	useEffect,
	useState,
	useSyncExternalStore,
} from "react";
import type { UpdateEvents } from "../../common/types.ts";
import type { PortraitJerseys } from "../../worker/util/portraitJerseys.ts";
import {
	portraitJerseyFor,
	portraitJerseyKey,
} from "../../common/portraitJerseyKey.ts";
import { local, useLocal } from "./local.ts";
import { toWorker } from "./toWorker.ts";

// A PLAYER'S PORTRAIT IN HIS TEAM'S OWN JERSEY: when the league has a picture
// of the team's uniform (Team Gear's 3D uniforms, Team Info), the faces.js
// jersey is that picture (see portraitJersey.ts) - otherwise the plain one
// in the team's colors, as before. Which picture a face wears is told by the
// look it is drawn in (see worker/util/portraitJerseys.ts), so every page
// that draws a face gets it without being told - and by the season it is
// drawn for, where a page is about a past one (PortraitSeason), so a 2005
// face wears what its team wore in 2005.

// The season the faces under it are drawn for, where it isn't today's.
export const PortraitSeason = createContext<number | undefined>(undefined);

// The league's pictures by look - asked for once a league, and again when a
// team's look may have changed (or at the next update, if it went unanswered).
let book: { lid: number; jerseys: PortraitJerseys; again: boolean } | undefined;
let asking: number | undefined;
let version = 0;
const listeners = new Set<() => void>();
const tell = () => {
	version++;
	for (const listener of listeners) {
		listener();
	}
};

const ask = (lid: number) => {
	if (asking === lid) {
		return;
	}
	asking = lid;
	void (async () => {
		let jerseys: PortraitJerseys | undefined;
		try {
			jerseys = await toWorker("main", "getPortraitJerseys", undefined);
		} catch {
			// (No pictures, then: the plain jersey.)
		}
		if (asking !== lid) {
			// (Asked again since, or for another league.)
			return;
		}
		asking = undefined;
		if (local.getState().lid === lid) {
			// (A shared league catching up answers nothing: the plain jersey
			// till it's asked again.)
			book = {
				lid,
				jerseys: jerseys ?? { skins: [], byKey: {} },
				again: !jerseys,
			};
			tell();
		}
	})();
};

// A team's look may have changed: ask again, if anything has asked yet.
export const portraitJerseysOnUpdate = (updateEvents: UpdateEvents) => {
	if (
		book &&
		(book.again ||
			updateEvents.includes("team") ||
			updateEvents.includes("newPhase"))
	) {
		asking = undefined;
		ask(book.lid);
	}
};

const subscribe = (listener: () => void) => {
	listeners.add(listener);
	return () => {
		listeners.delete(listener);
	};
};
const getVersion = () => version;

// Each picture worn, ready for faces.js: its jersey id there, once made.
const made = new Map<string, Promise<string | undefined>>();
const ready = new Map<string, string | undefined>();

type Skins = PortraitJerseys["skins"][number];

const wantedOf = (skins: Skins, colors: [string, string, string]) =>
	`${skins.home ?? ""}|${skins.away ?? ""}|${colors.join(",")}`;

// The picture made into a faces.js jersey, once.
const makeOnce = (skins: Skins, colors: [string, string, string]) => {
	const wanted = wantedOf(skins, colors);
	let promise = made.get(wanted);
	if (!promise) {
		promise = (async () => {
			const { makePortraitJersey } = await import("./portraitJerseyMake.ts");
			return makePortraitJersey(skins, colors);
		})().catch((error) => {
			console.error(error);
			return undefined;
		});
		made.set(wanted, promise);
	}
	return promise;
};

// The league's book of pictures, asked for if it hasn't been (undefined if
// it doesn't come within a few seconds).
const bookNow = async (lid: number) => {
	if (book?.lid !== lid) {
		ask(lid);
		await new Promise<void>((resolve) => {
			const done = () => {
				unsubscribe();
				clearTimeout(timer);
				resolve();
			};
			const unsubscribe = subscribe(() => {
				if (book?.lid === lid) {
					done();
				}
			});
			const timer = setTimeout(done, 5000);
		});
	}
	return book?.lid === lid ? book : undefined;
};

// usePortraitJersey's jersey for a face drawn outside React (a picture of it,
// see glancePictures.ts): the faces.js jersey a face in these colors and this
// jersey style wears in this season, for this team, if its team has a
// picture - else undefined (the plain jersey).
export const portraitJerseyNow = async (
	colors: [string, string, string],
	jersey: string,
	season: number,
	tid: number,
): Promise<string | undefined> => {
	const { lid } = local.getState();
	if (__SPORT !== "basketball" || lid === undefined) {
		return undefined;
	}
	const key = portraitJerseyKey(colors, jersey);
	const known = key === undefined ? undefined : await bookNow(lid);
	if (!known) {
		return undefined;
	}
	const i = portraitJerseyFor(known.jerseys.byKey, key!, season, tid);
	const skins = i === undefined ? undefined : known.jerseys.skins[i];
	return skins ? makeOnce(skins, colors) : undefined;
};

// The faces.js jersey a face in these colors and this jersey style wears (in
// this season, if not today's), if its team has a picture - undefined (the
// plain jersey) until it's ready. `tid`: the team whose look it is, where the
// page knows (a look two teams share is found by it).
export const usePortraitJersey = (
	colors: [string, string, string],
	jersey: string,
	off?: boolean,
	season?: number,
	tid?: number,
): string | undefined => {
	const { lid } = useLocal(["lid"]);
	const pageSeason = useContext(PortraitSeason);
	const then = season ?? pageSeason;
	useSyncExternalStore(subscribe, getVersion);
	const key =
		__SPORT === "basketball" && !off
			? portraitJerseyKey(colors, jersey)
			: undefined;
	const needBook = key !== undefined && lid !== undefined && book?.lid !== lid;
	useEffect(() => {
		if (needBook) {
			ask(lid!);
		}
	}, [needBook, lid]);
	let skins;
	if (key !== undefined && book && book.lid === lid) {
		const i = portraitJerseyFor(book.jerseys.byKey, key, then, tid);
		skins = i === undefined ? undefined : book.jerseys.skins[i];
	}
	const wanted = skins ? wantedOf(skins, colors) : undefined;
	const [, setReady] = useState(0);
	useEffect(() => {
		if (wanted === undefined || ready.has(wanted)) {
			return;
		}
		let live = true;
		void makeOnce(skins!, colors).then((id) => {
			ready.set(wanted, id);
			if (live) {
				setReady((n) => n + 1);
			}
		});
		return () => {
			live = false;
		};
		// (wanted says everything skins and colors do.)
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [wanted]);
	return wanted === undefined ? undefined : ready.get(wanted);
};
