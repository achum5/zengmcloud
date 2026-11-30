import { useEffect, useState } from "react";
import {
	importedForSeason,
	type CardTemplate,
} from "../../common/cardTemplate.ts";
import { templateForSeason } from "../../common/cardTemplateDefaults.ts";
import { toWorker } from "./toWorker.ts";

// The design a card is drawn in: an imported one for its season (Global
// Settings > Trading Cards) if any fits, otherwise the default for its era.
// Imported designs are asked for once and kept until they are saved again.

let asked: Promise<void> | undefined;
let imported: CardTemplate[] = [];
const listeners = new Set<() => void>();

const load = () => {
	asked ??= (async () => {
		try {
			imported = await toWorker("main", "getCardTemplates", undefined);
		} catch {
			return;
		}
		for (const listener of listeners) {
			listener();
		}
	})();
	return asked;
};

export const reloadCardTemplates = () => {
	asked = undefined;
	void load();
};

export const useCardTemplate = (season: number, pid: number) => {
	const [, setVersion] = useState(0);
	useEffect(() => {
		const listener = () => {
			setVersion((n) => n + 1);
		};
		listeners.add(listener);
		void load();
		return () => {
			listeners.delete(listener);
		};
	}, []);
	return importedForSeason(imported, season, pid) ?? templateForSeason(season);
};
