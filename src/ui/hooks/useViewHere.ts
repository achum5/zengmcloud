import { useEffect, useState } from "react";
import type { UpdateEvent, View, ViewsKeys } from "../../common/types.ts";
import type { RouteParams, ViewId } from "../router/types.ts";
import { toWorker } from "../util/toWorker.ts";
import { subscribeToUpdateEvents } from "../util/updateEventListeners.ts";

// A PAGE'S DATA WITHOUT GOING TO IT, for showing it over another: loaded as
// the page's own is (see viewManager), and kept up as its is, with each thing
// that happens in the league. Undefined till it's here.
export const useViewHere = <Id extends ViewId & ViewsKeys>(
	viewId: Id,
	params: Omit<RouteParams<Id>, "lid">,
) => {
	const key = JSON.stringify([viewId, params]);
	const [loaded, setLoaded] = useState<{ key: string; data: View<Id> }>();

	useEffect(() => {
		let stopped = false;
		let running = false;
		let prevInputs: unknown;
		let data: Record<string, unknown> = {};
		let keep: string[] = [];
		// (What's happened since it was last asked for.)
		const waiting = new Set<UpdateEvent>(["firstRun"]);

		const load = async () => {
			if (running) {
				return;
			}
			running = true;
			while (waiting.size > 0 && !stopped) {
				const updateEvents = new Set(waiting);
				waiting.clear();
				try {
					const result = await toWorker("main", "runBeforeLeague", {
						viewId,
						params,
						ctxBBGM: {},
						updateEvents,
						prevOutput: Object.fromEntries(
							keep
								.filter((name) => Object.hasOwn(data, name))
								.map((name) => [name, data[name]]),
						),
						prevInputs,
					});
					if (result && !stopped) {
						prevInputs = result.inputs;
						keep = result.keepPrevOutputKeys ?? [];
						if (Object.keys(result.data).length > 0) {
							data = { ...data, ...result.data };
							setLoaded({ key, data: data as View<Id> });
						}
					}
				} catch (error) {
					console.error(error);
				}
			}
			running = false;
		};

		void load();
		const unsubscribe = subscribeToUpdateEvents((updateEvents) => {
			for (const updateEvent of updateEvents) {
				waiting.add(updateEvent);
			}
			void load();
		});
		return () => {
			stopped = true;
			unsubscribe();
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [key]);

	return loaded?.key === key ? loaded.data : undefined;
};
