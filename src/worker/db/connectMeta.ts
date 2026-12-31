import type { CardTemplate } from "../../common/cardTemplate.ts";
import type { RealGear } from "../../common/realGear.ts";
import type { RealBalls } from "../../common/realBall.ts";
import type { RealTrophyShapes } from "../../common/realTrophyShapes.ts";
import type {
	RealAllStar,
	RealLeagueLogos,
	RealLeagueNames,
} from "../../common/realTeamLooks.ts";
import type { RealShoes } from "../../common/realShoes.ts";
import type {
	DBSchema,
	IDBPDatabase,
	IDBPTransaction,
	StoreNames,
} from "@dumbmatter/idb";
import type {
	League,
	NationalBroadcast,
	Options,
	RealPlayerPhotos,
	RealSchoolInfo,
	RealTeamInfo,
} from "../../common/types.ts";
import type { Settings } from "../views/settings.ts";
import connectIndexedDB from "./connectIndexedDB.ts";
import type { KeyboardShortcutsLocal } from "../../ui/util/keyboardShortcuts.ts";
import { env } from "../util/env.ts";
import type { LeagueDatabases } from "./leagueDatabase.ts";
import type { UnfinishedLeagues } from "../core/league/unfinishedLeagues.ts";

// Value type for each key in the attributes store
export type MetaAttributes = {
	defaultSettingsOverrides: Partial<Settings>;
	keyboardShortcuts: KeyboardShortcutsLocal;
	lastChangesVersion: string;
	nagged: number;
	naggedMailingList: number;
	options: Partial<Options>;
	realPlayerPhotos: RealPlayerPhotos;
	realTeamInfo: RealTeamInfo;
	unfinishedLeagues: UnfinishedLeagues;
	leagueDatabases: LeagueDatabases;
	// The link Team Info was loaded from, kept up to date with
	// (core/league/realTeamInfoFile.ts); null: none (edited by hand).
	realTeamInfoLink: { url: string; hash?: string; at?: number } | null;
	// School Info, Team Info for the college level (see realSchoolInfoSchema).
	realSchoolInfo: RealSchoolInfo;
	// The national networks the Real Team Info file listed (see
	// realNationalSchema).
	realNational: NationalBroadcast[];
	// The championship trophy it carried (see realTrophySchema).
	realTrophy: string;
	// And its shapes, by season (see realTrophyShapesSchema).
	realTrophyShapes: RealTrophyShapes;
	// The All-Star game's look it carried (see realAllStarSchema).
	realAllStar: RealAllStar;
	// The pro and college leagues' logos it carried (realLeagueLogosSchema).
	realLeagueLogos: RealLeagueLogos;
	// And names (realLeagueNamesSchema).
	realLeagueNames: RealLeagueNames;
	// The real shoes it listed, and who wore them (see realShoesSchema).
	realShoes: RealShoes;
	// What it listed the real players in, season by season (see
	// realGearSchema).
	realGear: RealGear;
	// The game balls it listed, by season (see realBallsSchema).
	realBall: RealBalls;
	// Card designs imported in Global Settings > Trading Cards.
	cardTemplates: CardTemplate[];
	// The newest "what's changed" entry this device has shown (see
	// checkCloudChanges), and its name in a synced room.
	lastCloudChange: number;
	syncDeviceName: string;
	// Durable per-device forensic rings; see phaseForensics.ts and
	// injuryForensics.ts. Typed loosely here so the db layer doesn't import
	// worker core modules.
	phaseForensics: unknown[];
	injuryForensics: unknown[];
	// Which copy of the game on this device syncs a shared league (see
	// core/sync/instanceOwner.ts).
	syncInstanceOwner: { id: string; lid: number; at: number };
	// The Speed Log page's log (collegeLevel/speedLog.ts).
	collegeSpeedLog: { on: boolean; lines: string[] };
};

// export is needed just for https://github.com/microsoft/TypeScript/issues/59951
export interface MetaDB extends DBSchema {
	achievements: {
		key: number;
		value: {
			slug: string;
			difficulty?: "normal" | "hard" | "insane";
		};
	};
	attributes: {
		key: keyof MetaAttributes;
		value: MetaAttributes[keyof MetaAttributes];
	};
	leagues: {
		value: League;
		key: number;
		autoIncrementKeyPath: "lid";
	};
}

const create = (db: IDBPDatabase<MetaDB>) => {
	db.createObjectStore("achievements", {
		keyPath: "aid",
		autoIncrement: true,
	});
	const attributeStore = db.createObjectStore("attributes");
	db.createObjectStore("leagues", {
		keyPath: "lid",
		autoIncrement: true,
	});
	attributeStore.put(0, "nagged");
	attributeStore.put(env.bbgmVersion, "lastChangesVersion");
};

type VersionChangeTransaction = IDBPTransaction<
	MetaDB,
	StoreNames<MetaDB>[],
	"versionchange"
>;

const migrate = async ({
	db,
	oldVersion,
	transaction,
}: {
	db: IDBPDatabase<MetaDB>;
	oldVersion: number;
	transaction: VersionChangeTransaction;
}) => {
	console.log(
		`Upgrading meta database from version ${oldVersion} to version ${db.version}`,
	);

	if (__SPORT === "basketball" || __SPORT === "football") {
		if (oldVersion < 7) {
			db.createObjectStore("achievements", {
				keyPath: "aid",
				autoIncrement: true,
			});
		}

		if (oldVersion < 8) {
			const attributeStore = db.createObjectStore("attributes");
			attributeStore.put(0, "nagged");
		}
	}

	if (oldVersion < 9) {
		for await (const cursor of transaction.objectStore("leagues")) {
			const league = cursor.value;

			let updated;
			if (league.imgURL === "/img/logos-primary/CHI.svg") {
				league.imgURL = "/img/logos-primary/CHW.svg";
				updated = true;
			} else if (league.imgURL === "/img/logos-secondary/CHI.svg") {
				league.imgURL = "/img/logos-secondary/CHW.svg";
				updated = true;
			}

			if (updated) {
				await cursor.update(league);
			}
		}
	}
};

const connectMeta = () =>
	connectIndexedDB<MetaDB>({
		name: "meta",
		version: 9,
		lid: -1,
		create,
		migrate,
	});

export default connectMeta;
