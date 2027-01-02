import { panAmBanners, panAmNumbers, panAmStudents } from "./panAmStands.ts";
import { atPanAm } from "./panAm.ts";
import { kohlBanners, kohlFlags, kohlHockey } from "./kohlBanners.ts";
import { kohlCrest } from "./kohlMark.ts";
import { kohlStudents, kohlStripes, seatKohl } from "./kohlStudents.ts";
import { atKohl, kohlLines, kohlStripeOpponent } from "./kohl.ts";
import { mackeyBanners, mackeyConference } from "./mackeyBanners.ts";
import { mackeyCrest } from "./mackeyMark.ts";
import { ruppBanners } from "./ruppBanners.ts";
import { ruppCrest } from "./ruppMark.ts";
import { paintCrew, seatMackey, mackeyStudents } from "./mackeyStudents.ts";
import { atMackey, mackeyLines } from "./mackey.ts";
import { ruppStudents } from "./ruppStudents.ts";
import { atRupp } from "./rupp.ts";
import { phillyBanners } from "./phillyBanners.ts";
import { phillyCrest } from "./phillyMark.ts";
import { gardenBoardCrest, gardenBoardFor } from "./gardenBoard.ts";
import { gardenBanners } from "./gardenBanners.ts";
import { gardenPadFor, paintGardenPad } from "./gardenPad.ts";
import { msgStudents } from "./msgStudents.ts";
import { capitalStudents } from "./capitalStudents.ts";
import { fedexStudents } from "./fedexStudents.ts";
import { fiservStudents } from "./fiservStudents.ts";
import { OLD_FACES } from "./oldBoards.ts";
import { detailNow, onDetailChange } from "./detail.ts";
import { isCollegeGid, schoolSideSid } from "../../../../common/college.ts";
import { type CourtInk, courtInkOf } from "../../../../common/courtInks.ts";
import { schoolCourtColors } from "../../../../common/courtMarks.ts";
import type { CourtStyle } from "../../../../common/types.ts";
import type { PlayerFace } from "../../../util/playerFaces.ts";
import {
	courtsideFor,
	FLOOR_EDGE,
	bannersHung,
	paintBanners,
	paintBench,
	paintBoards,
	paintRafters,
	paintBasketPrint,
	paintChairCrest,
	paintStanchionPanel,
	paintStands,
	paintTable,
	teamColor,
} from "./arena.ts";
import { bannerOrder } from "../../../../common/realBanners.ts";
import { type AdPlan, adPlanFor } from "./arenaAds.ts";
import { type BoardFace, boardFacesIn } from "./boardArt.ts";
import { bareFronts, facesOnBoards } from "./boardScreens.ts";
import { arenaSpecFor } from "./arenaSpec.ts";
import {
	bannerLogoURLs,
	bannersWantTrophy,
	LEAGUE_TROPHY,
	loadBannerFonts,
	barnBannerLooks,
	barnWall,
	styledBanners,
} from "./bannerStyle.ts";
import {
	homeBenchLeft,
	isOldBuilding,
	oldFronts,
	type Bowl,
	bowlLetGo,
	bowlLoaded,
	buildingBoard,
	buildingFloor,
	collegeBuilding,
	loadBowl,
	barnDeckFor,
} from "./bowlData.ts";
import { fanLooks, paintFanPool, seatCrowd } from "./bowlFans.ts";
import { nearRowPeople, roundSeat } from "./nearRowPeople.ts";
import type { PicCanvas } from "./canvases.ts";
import type { RosterPlayer } from "./courtInput.ts";
import type { Painted } from "./courtFrames.ts";
import { changed, type CourtLook, type Deps, memoCell } from "./courtGame.ts";
import type { CourtPicture } from "./courtTexture.ts";
import { crewBody } from "./crew.ts";
import { crewFor, type CrewMember } from "./crewWho.ts";
import { crowdFaces, crowdFacesMade, type CrowdFace } from "./crowdFaces.ts";
import {
	headColors,
	headSet,
	headsWaitedOn,
	holdLaterHeads,
	loadFaceTex,
	loadHead,
	profileOf,
	type HeadsHow,
	type HeadSet,
	type HeadSprite,
} from "./faces.ts";
import {
	brandsOf,
	casualClothes,
	gearFor,
	hemFor,
	kitsFor,
	type Look,
} from "./dress.ts";
import { shade } from "./colors.ts";
import { type FloorAround, floorAround, type OwnFloor } from "./floorAround.ts";
import { setBallSeason } from "./gameBall.ts";
import { LOOK } from "./gpu/look.ts";
import { boardFetch } from "./gpu/scoreboard.ts";
import { gpuHere } from "./gpu/setting.ts";
import { coarseHere } from "./here.ts";
import { type HouseNight, houseEnergy, houseFill } from "./houseNight.ts";
import { makeJumbotron } from "./jumbotron.ts";
import { dressKit, type KitArt, kitArtsFor, kitSkinChoices } from "./kitArt.ts";
import { logoPicture, picturesOf } from "./logoPicture.ts";
import {
	loadMesh,
	MESH_KINDS,
	meshLocals,
	meshReady,
	type ShoeShape,
} from "./meshBody.ts";
import {
	type NeutralHost,
	gameBowlKey,
	gameVenueName,
	neutralHost,
	siteOf,
} from "./neutralSite.ts";
import { bodyOf, type Body, MESH_BUILD } from "./poses.ts";
import { physiqueOf } from "./ratings.ts";
import { logLine } from "./runLog.ts";
import type { StandsPaint } from "./scene.ts";
import { scorersTableFor } from "./scorersTable.ts";
import { gearMarksOf } from "./gearMarks.ts";
import { onShoeArt, shoeArtOf } from "./shoeArt.ts";
import { shoeArtsFrom } from "./shoeArtLoad.ts";
import { HEM_TODAY, shortsFlareFor } from "./shortsEra.ts";
import { STAFF_ON } from "./staffWear.ts";
import { STREET_ON, STREET_THIGH } from "./streetWear.ts";
import { qualityHere } from "./quality.ts";
import {
	arenaNone,
	COURT_ALONE,
	noArenaIn,
	onCourtAlone,
} from "./arenaNone.ts";
import type { Authored } from "./authored.ts";
import { gymVenueOf, inGym, loadGymRoom } from "./teamDay/gymGame.ts";
import { type PracticeGym, practiceGymOf } from "./teamDay/practiceGym.ts";
import { DEFAULT_PAD, type LooksOf } from "./pageTells.ts";
import type { RoomData } from "./teamDay/room.ts";
import { type Side, withEnds } from "./geometry.ts";
import type { ChampsTeam } from "./champs.ts";
import { COMMISSIONER, commissioner } from "./draftStage.ts";
import { paintTitleWall } from "./titleWall.ts";
import { PLAIN_PLAQUE, PLAIN_TROPHY, type TrophyShape } from "./trophyShape.ts";
import type {
	Answered,
	Ask,
	CourtSays,
	End,
	FloorSaid,
	PageSays,
} from "./wall.ts";

// THE GAME'S LOOKS AS THE COURT HAS THEM (step 4 of the phone overhaul, part
// 2b - see courtGame.ts): the players dressed - kits, the uniforms' own
// pictures, the warm-up tops' crests, their heads drawn from their faces,
// their bodies - the officials, coaches and photographers, and the
// building's pictures (its stands, boards, table, benches, banners, the
// board over center court, the bowl and its crowd, a practice gym), worked
// out here from what the page says of the game (see LooksOf), and what the
// page alone can have asked of it: each player's face as the league has it,
// the home floor as the 2D court draws it, the league's links to uniform
// pictures and its trophy.
//
// Worked out as the page's component did (see courtGame.ts memoCell and
// changed): each thing again only once what it is made from has changed,
// what was done once something changed done then, in the order its hooks
// had them; each picture loaded handed in as React's state was, the same
// one again changing nothing. At the start of the court's next frame (see
// turn) - and a moment after anything changes (see touch), so that what is
// loaded goes on while no frame is drawn (the court held - see TeamDay.tsx -
// or out of sight).

const MESH_HEAD = MESH_KINDS.includes("head");

// A player whose face is a photo is drawn in this, head to toe.
const SILHOUETTE = "#101012";
// (The league's trophy on a banner: its longer side, px.)
const TROPHY_PX = 512;
// (The later heads held no longer than this, ms, from the scene's start:
// see start.)
const START_HOLD_MOST_MS = 45_000;

const NO_LOOKS: LooksOf = {
	gid: undefined,
	season: undefined,
	teams: [],
	skinsNow: [undefined, undefined],
	arena: undefined,
	att: undefined,
	playoffs: false,
	ball: undefined,
	practiceGym: undefined,
	boardAds: undefined,
	ownScene: false,
	roster: [],
	starters: [[], []],
	title: false,
	trophy: undefined,
};

// What goes across the back of his jersey: everything after his first name.
const lastNameOf = (name: string | undefined): string => {
	const n = (name ?? "").trim();
	const i = n.indexOf(" ");
	return i < 0 ? n : n.slice(i + 1);
};

// The building's boards, painted the first time any of them is looked at:
// never, where there are none (a room of a team's day - see TeamDay.tsx).
const boardsWhenSeen = (
	paint: () => ReturnType<typeof paintBoards>,
): ReturnType<typeof paintBoards> => {
	let made: ReturnType<typeof paintBoards> | undefined;
	const of = () => (made ??= paint());
	return {
		get wall() {
			return of().wall;
		},
		get ribbon() {
			return of().ribbon;
		},
		get end() {
			return of().end;
		},
		get table() {
			return of().table;
		},
		get basket() {
			return of().basket;
		},
	};
};

// The rafters, painted when first drawn (see ArenaPaint's).
const raftersWhenDrawn = (
	...of: Parameters<typeof paintRafters>
): Painted["rafters"] => {
	let made: PicCanvas | undefined;
	return () => (made ??= paintRafters(...of));
};

// The home building that night (see LooksOf).
type Night = Pick<LooksOf, "arena" | "att" | "playoffs">;

// What is painted once a game of the building: all of it but what is painted
// again as the logos, the bowl come in.
type BuildingPaint = Omit<
	Painted,
	"rafters" | "banners" | "jumbotron" | "bowl" | keyof SignsPaint
>;
// How big a building's sign is kept (about as many px as it is shown in).
const SIGN_PX = 600;
// (The sponsors' pictures, no longer than this: as fine as the boards show
// them.)
const AD_PICTURE_PX = 256;

// Its boards' share of it: painted again as the logo, the sponsors'
// pictures and the lettering come in.
type SignsPaint = Pick<
	Painted,
	"boards" | "stanchion" | "basketPrint" | "basketPads" | "adPlan"
>;

// None of it, in a room of its own (see noArenaIn).
const buildingNone = (): BuildingPaint => {
	const { crowd, tableTop, tableFront, bench } = arenaNone();
	return {
		crowd,
		courtside: undefined,
		scorersTable: undefined,
		tableTop,
		tableFront,
		bench0: bench[0],
		bench1: bench[1],
		benchColors: undefined,
	};
};

// The building, painted once a game. (Out here, not in a closure of the
// model's own: what it hands out is kept all game - the stands, painted when
// first drawn, the boards - and keeps hold of whatever the closure it was
// made in had.)
const paintBuilding = (
	bowlKey: string,
	away: any,
	home: any,
	night: Night,
	gid: number | undefined,
	fans: CrowdFace[] | undefined,
	// A neutral floor's building (see neutralSite.ts): its boards, table
	// staff, baskets and seats the event's - the teams keep their benches
	// and their fans.
	host?: NeutralHost,
): BuildingPaint => {
	const a = {
		abbrev: away?.abbrev,
		name: away?.name,
		region: away?.region,
		colors: away?.colors,
	};
	const h = {
		sid: schoolSideSid(home),
		own: night.arena?.own,
		abbrev: home?.abbrev,
		name: home?.name,
		region: home?.region,
		colors: home?.colors,
	};
	const table = paintTable(h, a);
	// (Whose the building is.)
	const b = host ?? h;
	// The home building that night: as full as the gate and the team's hype
	// say (see houseNight.ts), its banners in the rafters.
	const building = night.arena;
	const crowd: HouseNight = {
		att: night.att,
		capacity: building?.capacity,
		hype: building?.hype,
		...(host ? { sold: true as const } : {}),
	};
	const nobody = night.att === 0;
	const seed = String(gid ?? 0);
	const spec = arenaSpecFor(b, barnDeckFor(bowlKey) ? bowlKey : undefined);
	// A playoff game: the home crowd's color-out (see paintStands) - not on
	// a neutral floor.
	const playoffs = night.playoffs && !host;
	// Half of them, for when the seats are emptier (see seatsAt).
	const sparse: HouseNight = {
		att: 0.5 * houseFill({ ...crowd, playoffs }),
		capacity: 1,
		hype: building?.hype,
	};
	const stands = (
		up: 0 | 1 | 2,
		seats: typeof crowd,
		end: 0 | undefined,
		clap = false,
	) => paintStands(h, a, seed, up, seats, end, fans, spec, playoffs, clap);
	// (The stands painted only once they are drawn: on the graphics card,
	// never - the bowl is drawn in their place. Nine pictures, 19 MB on a
	// phone.)
	let crowdPaint: StandsPaint | undefined;
	return {
		// (Nobody in the building, where nobody came - a shootaround: the
		// seats on the floor and the table as they stand, empty.)
		courtside: nobody
			? { ...courtsideFor(h, a, spec, fans), fans: [] }
			: courtsideFor(h, a, spec, fans),
		scorersTable: nobody
			? { ...scorersTableFor(b, fans, spec.courtside.deck), people: [], solid: [], solidFront: [] }
			: scorersTableFor(b, fans, spec.courtside.deck),
		crowd: () =>
			(crowdPaint ??= {
				stands: stands(0, crowd, undefined),
				standsUp: stands(1, crowd, undefined),
				standsWave: stands(2, crowd, undefined),
				standsClap: stands(0, crowd, undefined, true),
				standsSparse: stands(0, sparse, undefined),
				endStandsSparse: stands(0, sparse, 0),
				endStands: [0, 1, 2].map((up) => stands(up as 0 | 1 | 2, crowd, 0)) as [
					PicCanvas,
					PicCanvas,
					PicCanvas,
				],
			}),
		tableTop: table.top,
		tableFront: table.front,
		bench0: paintBench(a),
		bench1: paintBench(h),
		benchColors: [teamColor(a, 0, "#333a44"), teamColor(h, 0, "#333a44")] as [
			string,
			string,
		],
	};
};

// Something done once what it goes by has changed (React's useEffect): what
// it handed back to undo it done first, each time - and at the end.
const effectCell = () => {
	const cell: Deps & { off?: () => void } = {};
	return {
		run: (deps: readonly unknown[], f: () => (() => void) | void) => {
			if (changed(cell, deps)) {
				cell.off?.();
				cell.off = f() ?? undefined;
			}
		},
		// (Undone, and done again next time whatever it goes by.)
		stop: () => {
			cell.off?.();
			cell.off = undefined;
			cell.was = undefined;
		},
	};
};

// Each man's head, drawn from his face (see faces.ts).
type Head = { sprite?: HeadSprite; skin?: string };
// Each of the crew as drawn.
type CrewLook = { look: Look; body: Body; extra?: true; waiting?: boolean };

// WHAT THE FRAMES GO BY OF HOW THE GAME LOOKS, and what the page tells it.
export type CourtLooks = {
	// Each man's look and body; the officials, coaches and photographers
	// (those of a scene of its own there), each as drawn; the building's
	// pictures; the home floor's and the floor round it out to the stands.
	looks: Map<number, Look>;
	bodies: Map<number, Body>;
	crew: CrewMember[];
	crewLooks: Map<number, CrewLook>;
	sceneCrew: CrewMember[];
	paint: Painted;
	floor: CourtPicture | undefined;
	around: FloorAround | undefined;
	// (Painted with the crowd's faces - or with nobody to have them.)
	faced: boolean;
	// A title won: each side's shirts and caps (see champs.ts), the trophy
	// (see trophyShape.ts) and a college one's wall.
	champs: [ChampsTeam, ChampsTeam];
	trophyShape: TrophyShape;
	titleWall?: (side: Side) => PicCanvas | undefined;
	// The home team's bench the left one, in the building it is in (see
	// geometry.ts).
	homeLeft: boolean;
	// The players' heads and faces; heads still being made, faces still to
	// come in, and heads come in, all told (see courtFrames.ts warming).
	heads: Map<number, Head>;
	faces: Map<number, PlayerFace | null>;
	readonly headsDue: number;
	facesDue: number;
	// A scene of its own whose picture waits for its heads (see authored.ts
	// headsFirst): some of them still to come in.
	readonly headsWait: boolean;
	headsIn: number;
	// The building only to be had as one picture of it (see stillTaker.ts): which
	// one is wanted, while it is; the pictures still to come in that are on it;
	// the picture gone with its card; and taken - nothing it was made from needed
	// any more.
	readonly stillWanted: number | undefined;
	readonly stillDue: number;
	stillAgain: () => void;
	stillDone: () => void;
	// Nothing drawn till the players' body is here (see meshBody.ts).
	meshWait: boolean;
	// How the game looks, for the game (see courtGame.ts CourtLook).
	look: { current: CourtLook };
	// Worked out again from what has changed - at the start of each frame.
	turn: () => void;
	// Heard from the page: how the game looks, a player's face, the home
	// floor's picture, an answer to what was asked of it.
	hearLooks: (of: LooksOf) => void;
	hearFace: (pid: number, face: PlayerFace | null) => void;
	hearFloor: (floor: FloorSaid | undefined) => void;
	answered: (n: number, a: unknown, failed: boolean) => void;
	// The game's start over (staged far enough to show, or its pregame show
	// over): the heads held back till then let go of (see start).
	startDone: () => void;
	// From the court's start till it goes (the function handed back).
	start: () => () => void;
};

// (How a man's head is made here - see faces.ts loadHead `withDeep`: whole
// in a scene of its own; in a game his cast, and his head as made for while
// he is close as the step has it - see detail.ts.)
const headsWith = (scene: boolean): HeadsHow =>
	LOOK.head3d && (scene ? true : detailNow().close);

export const makeCourtLooks = ({
	court,
	scene,
}: {
	court: End<CourtSays, PageSays>;
	// (The page's scene of its own - its closures, so only ever a court on
	// the page's own thread: see courtGame.ts.)
	scene: { current: Authored | undefined };
}): CourtLooks => {
	const say = court.say;
	// WHAT THE PAGE HAS SAID: how the game looks.
	let of = NO_LOOKS;
	// WHAT WAS THE PAGE'S COMPONENT'S STATE: each picture as it is loaded -
	// each side's uniform's own and logo, the home team's ads, the crowd's
	// faces, the banners' logos (and the trophy), the bowl, the practice
	// gym's room and logo -, the players' body, a count for each time more
	// of the men's faces, heads, shoes and the crew's heads came in.
	let arts: [KitArt?, KitArt?] = [];
	let crests: [PicCanvas?, PicCanvas?] = [];
	let adPictures = new Map<string, PicCanvas>();
	// (The building's name as its own signs have it: see VenueName.)
	let signPicture: PicCanvas | undefined;
	let signEndPicture: PicCanvas | undefined;
	let facesIn = "";
	let fans: CrowdFace[] | undefined;
	let bannerLogos = new Map<string, PicCanvas>();
	let bowlData: Bowl | undefined;
	// (Which building couldn't be had, if this one can't.)
	let bowlNone: string | undefined;
	let gymData: RoomData | undefined;
	let gymLogo: { url: string; pic: PicCanvas | undefined } | undefined;
	let mesh: "loading" | "ok" | "failed" = meshReady() ? "ok" : "loading";
	let facesVersion = 0;
	let texVersion = 0;
	let shoeArts = 0;
	let crewVersion = 0;
	// (The first worked out: what is first loaded in the meantime.)
	let first = true;
	// (Each man's look kept from one time to the next unless what makes it
	// has changed: his pictures are kept by his look, and a new one for
	// everybody each time somebody's face came in had every one of them
	// made again.)
	const kept = new Map<number, { made: unknown[]; look: Look; body: Body }>();
	// (Each of the crew kept as he was till his own head comes in: a new
	// look for one is a new picture of his head to draw, a new body a new
	// man to make ready - for all of them each time one more head came in,
	// a scene with dozens of people of its own spent its first seconds
	// drawing them over and over.)
	let crewHeads = new Map<number, Head>();
	const crewKept = new Map<
		number,
		{ m: CrewMember; head: Head | undefined; one: CrewLook }
	>();
	// THE SCENE'S LIFE: goes when it does - and the heads it asked for and
	// that are not begun go with it (see faces.ts DeepJob).
	let life = new AbortController();
	// ITS HEADS AS A SET (see faces.ts HeadSet): the players', the officials'
	// and the coaches' - asked for once every player's face is in and his
	// head asked for, and the officials' and coaches' (see the crew's, below:
	// how many of them still to be asked for). The rest of the crew a set
	// of their own, each time the crew is.
	let headsIn: (() => void) | undefined;
	const menSet: HeadSet = headSet("the players, officials and coaches", () => {
		touch();
		headsIn?.();
		scene.current?.onHeads?.();
	});
	// (The players' heads asked for, not come back yet.)
	let headsDue = 0;
	let officialsLeft = Infinity;
	const menAsked = () => {
		if (
			officialsLeft <= 0 &&
			headsDue === 0 &&
			(of.roster as { pid: number }[]).every((p) => l.faces.has(p.pid))
		) {
			menSet.asked();
		}
	};
	// (Its start: the heads of the men not on the floor held till then -
	// see start.)
	let laterGo: (() => void) | undefined;
	// (Anything changed since the last turn; a turn asked for soon; begun.)
	let dirty = true;
	let soon: ReturnType<typeof setTimeout> | undefined;
	let started = false;
	// (The page's scene of its own, as last worked out from; the heads in
	// last told the page.)
	let sceneWas: Authored | undefined;
	let headsSaid = -1;
	// WHAT IS WORKED OUT, for the effects after (see render).
	let gid: number | undefined;
	let season: number | undefined;
	let away: any;
	let home: any;
	let gymKey: string | undefined;
	let gymUrl: string | undefined;
	let gymOn = false;
	// (In a room, not in the arena: none of its stands, boards or banners -
	// and, none of its floor either, nothing of it at all: see noArenaIn.)
	let indoors = false;
	let bare = false;
	// (Nothing round the court at all: see arenaNone.ts COURT_ALONE.)
	let alone = false;
	// (Nor anything of it painted: not while its one picture is being taken - see
	// stillTaker.ts.)
	let empty = false;
	let stillGoing = false;
	let stillOf: number | undefined;
	let stillN = 0;
	const stillDue = new Set<string>();
	let awayLogo: string | undefined;
	let homeLogo: string | undefined;
	let adURLs = "";
	// The lettering its boards are painted in - and that is in (see
	// boardArt.ts).
	let boardFaces = "";
	let bowlKey = "";
	// The floor round the court out to the stands: a floor picture's own
	// sides carried on out, or the apron's color, as far as the building's
	// own floor (see floorAround.ts) - again once it is known which it is.
	let floorSaid: FloorSaid | undefined;
	let ownFloor: OwnFloor | undefined;
	const layAround = () => {
		l.around = floorSaid
			? floorAround(
					FLOOR_EDGE,
					floorSaid.apron,
					floorSaid.own ? floorSaid.pic : undefined,
					ownFloor,
				)
			: undefined;
	};
	let real = false;
	let roster: RosterPlayer[] = [];

	const touch = () => {
		dirty = true;
		if (started && soon === undefined) {
			soon = setTimeout(() => {
				soon = undefined;
				l.turn();
			}, 0);
		}
	};

	// WHAT ONLY THE PAGE CAN HAVE, asked of it (see wall.ts Ask): each
	// answered as it comes back.
	let asked = 0;
	const waiting = new Map<
		number,
		{ ok: (a: unknown) => void; no: (e: Error) => void }
	>();
	const ask = <A extends Ask>(a: A): Promise<Answered<A>> =>
		new Promise<Answered<A>>((ok, no) => {
			asked += 1;
			waiting.set(asked, { ok: ok as (a: unknown) => void, no });
			say({ k: "ask", n: asked, ask: a });
		});
	// (On the page: see shoeArtPage.ts.)
	if (typeof document === "undefined") {
		shoeArtsFrom((ids) => ask({ what: "jerseySkins", ids }));
	}

	const gymOf = memoCell<PracticeGym | undefined>();
	const venueOf = memoCell<CourtLook["gym"]>();
	const hostOf = memoCell<NeutralHost | undefined>();
	const kitsOf = memoCell<ReturnType<typeof kitsFor>>();
	const dressedOf =
		memoCell<
			readonly [ReturnType<typeof dressKit>, ReturnType<typeof dressKit>]
		>();
	const paintOf = memoCell<BuildingPaint>();
	const adsOf = memoCell<AdPlan>();
	const signsOf = memoCell<SignsPaint>();
	const raftersOf = memoCell<Painted["rafters"]>();
	const bannersOf = memoCell<Painted["banners"]>();
	const jumbotronOf = memoCell<Painted["jumbotron"]>();
	const bowlOf = memoCell<Painted["bowl"]>();
	const chairCrestOf = memoCell<Painted["chairCrest"]>();
	const paintedOf = memoCell<Painted>();
	const appearanceOf = memoCell<{
		looks: Map<number, Look>;
		bodies: Map<number, Body>;
	}>();
	const crewOf = memoCell<CrewMember[]>();
	const workingOf = memoCell<CrewMember[]>();
	let everyCrew: CrewMember[] = [];
	const crewLooksOf = memoCell<Map<number, CrewLook>>();
	const sceneCrewOf = memoCell<CrewMember[]>();
	const lineInkOf = memoCell<CourtInk>();
	const warmupsOf = memoCell<[string, string]>();
	const teamColorsOf = memoCell<[string, string][]>();
	const champsOf = memoCell<{
		teams: [ChampsTeam, ChampsTeam];
		wall: (side: Side) => PicCanvas | undefined;
	}>();
	const onGymRoom = effectCell();
	const onGymLogo = effectCell();
	const onArts = effectCell();
	const onCrests = effectCell();
	const onAds = effectCell();
	const onSign = effectCell();
	const onBoardFaces = effectCell();
	const onFans = effectCell();
	const onBannerLogos = effectCell();
	const onBowl = effectCell();
	const onMesh = effectCell();
	const onMeshSaid = effectCell();
	const onTex = effectCell();
	const onCrew = effectCell();
	const effectCells = [
		onGymRoom,
		onGymLogo,
		onArts,
		onCrests,
		onAds,
		onSign,
		onBoardFaces,
		onFans,
		onBannerLogos,
		onBowl,
		onMesh,
		onMeshSaid,
		onTex,
		onCrew,
	];

	const l: CourtLooks = {
		looks: new Map(),
		bodies: new Map(),
		champs: [{ college: false }, { college: false }],
		trophyShape: PLAIN_TROPHY,
		crew: [],
		crewLooks: new Map(),
		sceneCrew: [],
		paint: undefined as never,
		floor: undefined,
		around: undefined,
		faced: false,
		heads: new Map(),
		faces: new Map(),
		get headsDue() {
			return headsDue;
		},
		facesDue: 0,
		get stillWanted() {
			return stillGoing ? stillN : undefined;
		},
		get stillDue() {
			return stillDue.size;
		},
		stillAgain: () => {
			if (stillOf !== undefined) {
				stillOf = undefined;
				touch();
			}
		},
		stillDone: () => {
			stillGoing = false;
			bowlData = undefined;
			bowlLetGo();
			touch();
		},
		get headsWait() {
			return !!scene.current?.headsFirst && !menSet.shown;
		},
		headsIn: 0,
		homeLeft: false,
		meshWait: mesh === "loading",
		look: { current: undefined as never },
		turn: () => {
			if (scene.current !== sceneWas) {
				sceneWas = scene.current;
				dirty = true;
			}
			// (Each change worked out, and anything it changed after it - as
			// the page was drawn again after an effect of its set its state.)
			for (let k = 0; dirty && k < 8; k++) {
				dirty = false;
				render();
				effects();
				tell();
			}
		},
		hearLooks: (m) => {
			of = m;
			// The ball that season's (see gameBall.ts BALL_ERAS) - the
			// league's real one, if it has it (see common/realBall.ts).
			setBallSeason(m.season, m.ball);
			touch();
		},
		hearFace: (pid, face) => {
			const faces = l.faces;
			if (faces.get(pid) === face) {
				return;
			}
			faces.set(pid, face);
			facesVersion += 1;
			touch();
			// (His face still the one he has; something new to draw.)
			const current = () => faces.get(pid) === face;
			const bump = () => {
				facesVersion += 1;
				touch();
			};
			// A photo face is drawn as a silhouette - no head to load.
			if (face?.imgURL) {
				l.heads.delete(pid);
				menAsked();
				return;
			}
			const team = of.roster.find((p) => p.pid === pid)?.team;
			const colors = team === 0 ? of.teams[1]?.colors : of.teams[0]?.colors;
			const sc = scene.current;
			headsDue += 1;
			void (
				sc?.head
					? sc.head(pid, face?.face, face?.colors ?? colors, {
							rank: 0,
							signal: life.signal,
							set: menSet,
						})
					: loadHead(
							face?.face,
							face?.colors ?? colors,
							false,
							// (His face painted on a head of the mesh's own, if it
							// has one: the court's drawn head on him otherwise.)
							MESH_HEAD,
							// (His head with depth: see gpu/look.ts.)
							headsWith(!!sc),
							// (A starter's first, with the officials': the men on
							// the floor - then the benches.)
							of.starters[team === 0 ? 0 : 1].includes(pid) ? 0 : 1,
							life.signal,
							menSet,
						)
			)
				.then((head) => {
					if (current()) {
						l.heads.set(pid, head);
						l.headsIn += 1;
						bump();
					}
				})
				.finally(() => {
					headsDue -= 1;
					menAsked();
				});
		},
		hearFloor: (floor) => {
			l.floor = floor?.pic;
			floorSaid = floor;
			layAround();
		},
		answered: (n, a, failed) => {
			const w = waiting.get(n);
			if (!w) {
				return;
			}
			waiting.delete(n);
			if (failed) {
				w.no(new Error("not to be had from the page"));
			} else {
				w.ok(a);
			}
		},
		startDone: () => {
			laterGo?.();
		},
		start: () => {
			started = true;
			if (life.signal.aborted) {
				life = new AbortController();
			}
			const ends = life;
			// (Each real shoe's picture, as it comes in - see shoeArt.ts.)
			const offShoes = onShoeArt(() => {
				shoeArts += 1;
				touch();
			});
			// (The step of detail changed: the crowd's faces wanted now, say
			// - see onFans.)
			const offDetail = onDetailChange(touch);
			// ITS START, ONE THING AT A TIME: the heads with depth of the men
			// not on the floor (the benches', the crew's) held till the game's
			// first part is staged - or the pregame show is over, or
			// START_HOLD_MOST_MS on (see faces.ts holdLaterHeads); a game's
			// own scene only, on a phone: it is the memory of both at once
			// there. (A computer has it, and its benches' faces stayed drawn
			// flat, with all the rest of the set, till a game was staged.)
			let most: ReturnType<typeof setTimeout> | undefined;
			// (A scene's own that waits on its men's heads: see faces.ts
			// HEAD_GAP_MS.)
			if (scene.current?.onHeads) {
				headsIn = headsWaitedOn();
			}
			if (!scene.current && coarseHere()) {
				const release = holdLaterHeads();
				laterGo = release;
				most = setTimeout(release, START_HOLD_MOST_MS);
			}
			dirty = true;
			l.turn();
			return () => {
				started = false;
				clearTimeout(soon);
				soon = undefined;
				ends.abort();
				offShoes();
				offDetail();
				clearTimeout(most);
				laterGo?.();
				laterGo = undefined;
				headsIn?.();
				for (const e of effectCells) {
					e.stop();
				}
			};
		},
	};

	// HOW THE GAME LOOKS, worked out (as the page's component was drawn).
	const render = () => {
		const sc = scene.current;
		gid = of.gid;
		season = of.season;
		roster = of.roster;
		// Display order, same as the 2D court: [away (attacks left), home].
		away = of.teams[1];
		home = of.teams[0];
		const schoolSid = schoolSideSid(home);
		// A neutral floor (a college tournament's, an event's - see
		// neutralSite.ts): the building and its floor the event's, in its
		// city, never the better seed's.
		const site = siteOf(of.arena);
		// A scrimmage in the team's own practice gym (see
		// teamDay/gymGame.ts): played there, not in its arena - drawn so on
		// the graphics card (off it, the arena as ever).
		const ownScene = of.ownScene;
		const practiceGym = of.practiceGym;
		const gym = gymOf([practiceGym, ownScene], () =>
			ownScene ? undefined : practiceGymOf({ practiceGym }),
		);
		gymKey = gym && gpuHere() ? JSON.stringify(gym) : undefined;
		gymUrl = gym?.imgURL ?? gym?.imgURLSmall;
		const gymPic = gymLogo && gymLogo.url === gymUrl ? gymLogo.pic : undefined;
		const gymVenue = venueOf([gymKey, gymData, gymPic], () =>
			gymKey === undefined || !gym
				? undefined
				: gymVenueOf(gym, gymData, gymPic),
		);
		gymOn = !!gymVenue;
		alone = gpuHere() && !sc && !gymOn && qualityHere().arena !== "all";
		// (A game new here, or its picture gone with the card it was on: taken
		// again.)
		const stillNow = alone && qualityHere().arena === "still" ? gid : undefined;
		if (stillNow !== stillOf) {
			stillOf = stillNow;
			stillGoing = stillNow !== undefined;
			stillN += 1;
		}
		empty = alone && !stillGoing;
		bare = empty || noArenaIn(sc?.venue);
		// The bowl built in Blender, by its key (see below):
		// (The home team's own building, if it is one of the real ones built
		// - see bowlData.ts ARENA_BOWLS - or a school's, by its seats that
		// night.)
		bowlKey = gameBowlKey(home, season, of.arena);
		const rafterLooks = barnBannerLooks(of.arena, bowlKey, schoolSid, season);
		// (Which bench is the home team's there: as the game is staged - see
		// neutralSite.ts homeLeftOf. A scene's own stands as it was laid out.)
		const left = !sc && !practiceGym && homeBenchLeft(bowlKey);
		l.homeLeft = left;
		indoors = empty || gymOn || !!sc?.venue?.room;
		const host = hostOf(
			[
				gid,
				site?.city,
				site?.event,
				site?.court?.floorImageURL,
				site?.court?.decals,
				home?.tid,
			],
			() =>
				site && typeof home?.tid === "number"
					? neutralHost(home.tid, site)
					: undefined,
		);
		// (Whose floor it is.)
		const floorHome = host ?? home;

		const kits = kitsOf([gid], () => kitsFor(away, home));
		// Each side's uniform drawn from a picture, if its team has one (see
		// kitArt.ts kitArtsFor).
		const dressed = dressedOf(
			[kits, arts],
			() => [dressKit(kits[0], arts[0]), dressKit(kits[1], arts[1])] as const,
		);
		// Each side's logo, drawn small, for the front of its warm-up tops.
		awayLogo = away?.imgURL || away?.imgURLSmall;
		homeLogo = home?.imgURL || home?.imgURLSmall;
		// The team's own pictures for its arena ads, once loaded (see adsFor).
		const ownAds: CourtStyle["arenaAds"] = host
			? undefined
			: [
					...(of.arena?.named?.ads ?? []),
					...(of.boardAds ?? home?.court?.arenaAds ?? []),
				];
		adURLs = (ownAds ?? [])
			.map((a) => a.imageURL)
			.filter((u): u is string => !!u)
			.join("\n");
		// Faces for the crowd, made in the background (see crowdFaces): the
		// stands painted again once they are ready, the same fans with faces
		// now - or with them from the start, if they were made for a court
		// before.
		if (first) {
			fans = crowdFacesMade();
		}
		// The building, painted once a game.
		const night: Night = {
			arena: of.arena,
			att: of.att,
			playoffs: of.playoffs,
		};
		const paint = paintOf([gid, fans, bare, left, bowlKey], () =>
			bare
				? buildingNone()
				: withEnds(left, false, () =>
						paintBuilding(bowlKey, away, home, night, gid, fans, host),
					),
		);
		// The building's sponsors (see adsFor), and what is on its boards.
		const old = !host && isOldBuilding(bowlKey);
		const fronts = host ? undefined : oldFronts(bowlKey);
		const plan = adsOf([gid, adPictures, old], () =>
			adPlanFor(
				host ? `site|${host.region}` : (home?.abbrev ?? home?.name ?? ""),
				(host ?? home)?.colors,
				ownAds,
				(url) => adPictures.get(url),
				old,
			),
		);
		const { ads } = plan;
		boardFaces = bare
			? ""
			: facesOnBoards(host ?? home, [
					...ads,
					...plan.plates,
					...[
						plan.arm,
						plan.pad,
						...Object.values(plan.painted ?? {}).flat(),
					].filter((ad) => typeof ad === "object"),
				])
					// (An old building's scoreboard's own.)
					.concat(old ? OLD_FACES : [])
					.join(" ");
		const signs = signsOf(
			[gid, ads, crests[1], facesIn, bare, empty, fronts, bowlKey, season, home?.region],
			(): SignsPaint => {
				if (bare && !empty) {
					return {
						boards: arenaNone().boards,
						stanchion: undefined,
						basketPrint: undefined,
						basketPads: undefined,
						adPlan: undefined,
					};
				}
				const b = host ?? {
					abbrev: home?.abbrev,
					name: home?.name,
					region: home?.region,
					colors: home?.colors,
				};
				const stanchion = paintStanchionPanel(b, b.colors?.[0] ?? "#8c1d40");
				// (A school's own two, where they aren't its first color.)
				const pads = host ? undefined : of.arena?.own?.pads;
				const basketPrint = paintBasketPrint(
					pads?.map((color) => paintStanchionPanel(b, color)) ?? [stanchion],
					plan.pad,
					plan.arm,
				);
				if (
					!host && !site && !practiceGym && !of.arena?.own && !plan.pad &&
					schoolSid !== undefined &&
					gardenPadFor(bowlKey, season, home?.region, home?.abbrev)
				) {
					paintGardenPad(basketPrint);
				}
				return {
					stanchion,
					basketPrint,
					basketPads: pads,
					adPlan: plan,
					boards: empty
						? arenaNone().boards
						: boardsWhenSeen(() =>
								paintBoards({
									home: b,
									ads,
									plates: plan.plates,
									old,
									fronts,
									...(plan.painted ? { signs: plan.painted } : {}),
									...(crests[1] && !host ? { logo: crests[1] } : {}),
								}),
							),
				};
			},
		);
		// The banners in the rafters - each title's in the team's colors and
		// logo that season - painted again once the logos (and the league's
		// trophy, if they show it) are in.
		// (None of what hangs over the court in one picture of the building seen
		// from under it: see stillTaker.ts.)
		const unhung = indoors || alone;
		const rafters = raftersOf([gid, bannerLogos, unhung], () =>
			unhung
				? arenaNone().rafters
				: raftersWhenDrawn(
						{
							abbrev: home?.abbrev,
							name: home?.name,
							region: home?.region,
							colors: home?.colors,
						},
						of.arena,
						bannerLogos,
					),
		);
		// The same banners' faces, for the cloth ones built in Blender - in
		// the team's own style, if Team Info gives it one (see
		// bannerStyle.ts).
		const banners = bannersOf([gid, bannerLogos, unhung, bowlKey, season, home?.region], () => {
			if (unhung) {
				return undefined;
			}
			const team = {
				abbrev: home?.abbrev,
				name: home?.name,
				region: home?.region,
				colors: home?.colors,
			};
			const building = rafterLooks;
			const faces = bannersHung(
				team,
				building,
				bannerLogos,
				building?.bannerStyle
					? {
							faces: styledBanners(
								building,
								{ ...team, imgURL: home?.imgURL },
								bannerLogos,
							),
							kinds: new Set(bannerOrder(building.bannerStyle)),
						}
					: undefined,
			);
			if (bowlKey === "college4" && atPanAm(home, schoolSid, season) &&
				home?.region === "New Mexico State" && !host && !site && !practiceGym &&
				!building?.own && !building?.bannerStyle) {
				return paintBanners([...panAmBanners(), ...panAmNumbers(), ...faces]);
			}
			if (bowlKey === "college2" && atKohl(home, schoolSid, season) &&
				home?.region === "Wisconsin" && !host && !site && !practiceGym &&
				!building?.own && !building?.bannerStyle) {
				return paintBanners([...kohlFlags(), ...kohlHockey(), ...kohlBanners(building?.titles ?? [], building?.retired ?? []), ...faces]);
			}
			if (bowlKey === "college3" && atMackey(home, schoolSid, season) &&
				home?.region === "Purdue" && !host && !site && !practiceGym &&
				!building?.own && !building?.bannerStyle) {
				return paintBanners([...mackeyBanners(building?.titles ?? []), ...mackeyConference(), ...faces]);
			}
			if (bowlKey === "college1" && atRupp(home, schoolSid, season) &&
				home?.region === "Kentucky" && !host && !site && !practiceGym &&
				!building?.own && !building?.bannerStyle) {
				return paintBanners([...ruppBanners(building?.titles ?? []), ...faces]);
			}
			if (of.arena?.phillyHome && season === 2027 && bowlKey === "philadelphia" &&
				home?.region === "Villanova" && home.abbrev === "MLN" && schoolSid !== undefined &&
				!host && !site && !of.arena.own && !of.arena.bannerStyle) {
				return paintBanners([...phillyBanners(), ...faces]);
			}
			const flag = bowlKey === "barn" && season === 2026 &&
				schoolSid !== undefined && !building?.own && !building?.site &&
				!of.arena?.bannerStyle;
			if (schoolSid !== undefined && !building?.own && !building?.site &&
				!building?.bannerStyle && gardenPadFor(bowlKey, season, home?.region, home?.abbrev)) {
				return paintBanners([...faces, ...gardenBanners()]);
			}
			return paintBanners(flag ? barnWall(faces) : faces);
		});
		const itsFloor = buildingFloor(bowlKey);
		if (itsFloor !== ownFloor) {
			ownFloor = itsFloor;
			layAround();
		}
		// The board over center court, its screens painted as they come up -
		// again once the logos are in. (Or, a building with its own boards,
		// those - see bowlData.ts COLLEGE_BOWLS.)
		const venueName = gameVenueName(home, season, of.arena)?.name;
		const boardKey = [
			season,
			home?.region,
			home?.abbrev,
			schoolSid,
			host,
			of.arena?.own,
			venueName,
			gid,
			crests,
			ads,
			facesIn,
			bowlKey,
			unhung,
			signPicture,
			signEndPicture,
		];
		const jumbotron = jumbotronOf(boardKey, () => {
			if (unhung) {
				return undefined;
			}
			const h = {
				sid: schoolSid,
				own: of.arena?.own,
				abbrev: home?.abbrev,
				name: home?.name,
				region: home?.region,
				colors: home?.colors,
				...(venueName ? { arena: venueName } : {}),
			};
			const a = {
				abbrev: away?.abbrev,
				name: away?.name,
				region: away?.region,
				colors: away?.colors,
			};
			const spec = arenaSpecFor(host ?? h, bowlKey).jumbotron;
			const own = buildingBoard(bowlKey) ? of.arena?.named?.board : undefined;
			const mackeyHome = !host && !site && !practiceGym && !own && !h.own &&
				bowlKey === "college3" && atMackey(h, h.sid, season);
			const kohl = !host && !site && !practiceGym && !own && !h.own &&
				bowlKey === "college2" && h.region === "Wisconsin" && atKohl(h, h.sid, season);
			const board = kohl ? "kohl" : mackeyHome ? "mackey" : buildingBoard(bowlKey) ?? spec.board;
			// (Built in Blender, for the card: fetched now.)
			if (gpuHere()) {
				boardFetch(board, own);
				boardFetch("clocks");
			}
			const rupp = !host && !site && !practiceGym && !own && !h.own &&
				bowlKey === "college1" && h.region === "Kentucky" && atRupp(h, h.sid, season);
			const mackey = mackeyHome && h.region === "Purdue";
			const nova = !host && !site && !practiceGym && !own && !of.arena?.own &&
				of.arena?.phillyHome && bowlKey === "philadelphia" && season === 2027 &&
				h.abbrev === "MLN" && h.region === "Villanova";
			const garden =
				!host && !site && !practiceGym && !of.arena?.own && !own &&
				gardenBoardFor(bowlKey, season, h);
			return makeJumbotron(
				spec.style,
				{
					home: kohl ? { ...h, abbrev: "WIS" } : mackey ? { ...h, abbrev: "PUR" } : garden ? { ...h, abbrev: "SJU" } : h,
					away: a,
					...(host ? { host } : {}),
					logos: kohl ? [crests[0], kohlCrest(crests[1])]
					: mackey ? [crests[0], mackeyCrest(crests[1])]
					: rupp ? [crests[0], ruppCrest(crests[1])]
					: nova ? [crests[0], phillyCrest(crests[1])]
						: garden ? [crests[0], gardenBoardCrest(crests[1])] : crests,
					ads,
					...(signPicture ? { sign: signPicture } : {}),
					...(signEndPicture ? { signEnd: signEndPicture } : {}),
					...(plan.painted ? { painted: plan.painted } : {}),
				},
				board,
				own,
			);
		});
		// The bowl built in Blender (see bowlGl.ts), for the game drawn on
		// the graphics card (see gpu/setting.ts), fetched once a visit - and
		// the crowd sat in it once a game, with faces once there are. (Its
		// key worked out above, with the board.)
		if (first) {
			bowlData = gpuHere() && !indoors ? bowlLoaded(bowlKey) : undefined;
		}
		const bowl = bowlOf([gid, fans, bowlData, indoors], () => {
			if (!bowlData || indoors) {
				return undefined;
			}
			const h = {
				sid: schoolSid,
				own: of.arena?.own,
				abbrev: home?.abbrev,
				name: home?.name,
				region: home?.region,
				colors: home?.colors,
			};
			const a = {
				abbrev: away?.abbrev,
				name: away?.name,
				region: away?.region,
				colors: away?.colors,
			};
			const seed = String(gid ?? 0);
			const building = of.arena;
			// (A neutral floor: no color-out, its crowd's sides by section.)
			const split = building?.site?.crowd?.fans;
			const playoffs = of.playoffs && !host;
			// How full and how loud, by the home team's hype (houseNight.ts)
			// - or, on a neutral floor, by the night (its crowd as announced).
			const houseNight: HouseNight = {
				att: of.att,
				capacity: building?.capacity,
				hype: building?.hype,
				...(host ? { sold: true as const } : {}),
			};
			const panAmHome = bowlKey === "college4" && !host && !site &&
				!practiceGym && !h.own && atPanAm(home, h.sid, season);
			const kohlHome = bowlKey === "college2" && !host && !site &&
				!practiceGym && !h.own && atKohl(home, h.sid, season);
			const stripe = kohlHome && !playoffs && h.region === "Wisconsin" &&
				kohlStripeOpponent(away, schoolSideSid(away));
			const looks = fanLooks(
				h,
				a,
				seed,
				fans,
				playoffs,
				houseEnergy({ ...houseNight, playoffs }),
				undefined,
				!!host,
				stripe ? ["#c5050c", "#ffffff"] :
				!host && !site && building?.phillyHome && bowlKey === "philadelphia" &&
				away?.abbrev === "ANN"
					? ["#ffffff", "#ffffff"]
					: undefined,
			);
			const spec = arenaSpecFor(host ?? h, bowlKey);
			const mackeyHome = bowlKey === "college3" && !host && !site &&
				!practiceGym && !h.own && atMackey(home, h.sid, season);
			const crowd = seatCrowd(
				bowlData,
				looks,
				// (The last crowd put up at this start once it has the
				// crowd's faces, where it is given any: see FanPool.last.)
				paintFanPool(looks, !!fans || !detailNow().crowd),
				seed,
				playoffs,
				houseNight,
				host ? (split ?? [0.25, 0.2]) : undefined,
				bowlKey === "barn" &&
					h.sid !== undefined &&
					h.abbrev === "MIN" &&
					!h.own &&
					!host,
				h.sid === undefined || h.own || host
					? undefined
					: panAmHome ? panAmStudents(bowlData)
					: kohlHome ? kohlStudents(bowlData)
					: mackeyHome
						? mackeyStudents(bowlData)
					: bowlKey === "college1" && atRupp(home, h.sid, season)
						? ruppStudents(bowlData)
					: bowlKey === "newyork" && h.abbrev === "QNS"
						? msgStudents(bowlData)
					: bowlKey === "washington" && h.abbrev === "WAS"
						? capitalStudents(bowlData)
						: bowlKey === "memphis" && h.abbrev === "MEM"
							? fedexStudents(bowlData)
							: bowlKey === "milwaukee" && h.abbrev === "MIL"
								? fiservStudents(bowlData)
								: undefined,
				mackeyHome && h.region === "Purdue" && !playoffs ? paintCrew(bowlData, looks) : undefined,
				stripe ? kohlStripes(bowlData) : undefined,
			);
			if (kohlHome) seatKohl(bowlData, crowd);
			if (mackeyHome) seatMackey(bowlData, crowd);
			return {
				data: bowlData,
				gardenRed:
					!host && !site && !practiceGym && !h.own &&
					gardenBoardFor(bowlKey, season, {
						...h,
						...(venueName ? { arena: venueName } : {}),
					}),
				hung: !!collegeBuilding(bowlKey)?.hung,
				clock: collegeBuilding(bowlKey)?.clock,
				old,
				bare: bareFronts(fronts),
				crowd,
				front: nearRowPeople(bowlData, looks, crowd, seed),
				round: roundSeat(bowlData, looks, crowd, seed),
				seatColor: panAmHome ? "#7a1a2a" : kohlHome ? "#a5141f" : spec.stands.seat,
				seatDark: spec.stands.seatDark,
				seatThird: spec.stands.seatThird,
				seatUpper: spec.stands.seatUpper,
				seatFourth: spec.stands.seatFourth,
				seatFifth: spec.stands.seatFifth,
				seatShell: spec.stands.seatShell,
				benchColor: spec.stands.bench,
				trimColor: spec.stands.trim ?? h?.colors?.[0],
			};
		});
		// (The finals trophy is on the floor, at center court, on every
		// court - see LiveCourt.)
		// (The benches' chairs have the building's team on their backs - on
		// a neutral floor, nobody.)
		const chairCrest = chairCrestOf([gid, crests[1], host], () =>
			paintChairCrest(host ? undefined : home, crests[1]),
		);
		const bowlSoon = gpuHere() && !indoors && !bowlData && bowlNone !== bowlKey;
		l.paint = paintedOf(
			[paint, signs, rafters, banners, jumbotron, bowl, bowlSoon, chairCrest],
			() => ({
				...paint,
				...signs,
				rafters,
				banners,
				jumbotron,
				bowl,
				bowlSoon,
				chairCrest,
			}),
		);
		l.faced = !!fans || indoors;

		// The players drawn from the body built in Blender (see
		// meshBody.ts) - nothing of the court drawn till it is here (the
		// sculpted players kept only for when it can't be had: offline,
		// say).
		real = mesh === "ok";
		l.meshWait = mesh === "loading";
		// (Faces still to come in: the first frames under black till they
		// are - see warming.)
		const faces = l.faces;
		l.facesDue = roster.reduce((n, p) => n + (faces.has(p.pid) ? 0 : 1), 0);

		const dress = sc?.dress;
		const appearance = appearanceOf(
			[
				roster,
				dressed,
				arts,
				crests,
				facesVersion,
				dress,
				real,
				texVersion,
				season,
				shoeArts,
			],
			() => {
				const looks = new Map<number, Look>();
				const bodies = new Map<number, Body>();
				for (const p of roster) {
					const f = faces.get(p.pid) ?? undefined;
					const head = l.heads.get(p.pid);
					const colors = headColors(f?.face);
					const team = p.team === 0 ? away : home;
					const kit = dressed[p.team as Side];
					const art = arts[p.team as Side];
					const crest = crests[p.team as Side];
					// (Drawn as a man: not a photo's silhouette, nor out hurt in
					// his street clothes.)
					// (Out hurt, in his street clothes, he is sculpted: the mesh
					// is a man in his uniform.)
					const man = real && !p.out;
					const made = [
						man,
						f,
						head,
						kit,
						art,
						crest,
						team,
						p.name,
						p.jerseyNumber,
						p.out,
						p.ratings,
						dress,
						season,
						shoeArtOf(f?.gear?.shoe?.art),
						shoeArtOf(f?.gear?.shoeRoad?.art),
						shoeArtOf(f?.realShoe),
						gearMarksOf(f?.realGear?.marks, brandsOf(f?.realGear, f?.gear)),
					];
					const was = kept.get(p.pid);
					if (was && was.made.every((x, i) => x === made[i])) {
						looks.set(p.pid, was.look);
						bodies.set(p.pid, was.body);
						continue;
					}
					looks.set(p.pid, {
						kit,
						...(art ? { kitArt: art } : {}),
						...(crest ? { crest } : {}),
						gear: gearFor(p.pid, kit, {
							colors: team?.colors,
							picks: f?.gear,
							realShoe: f?.realShoe,
							season,
							road: p.team === 0,
							hurt: f?.hurt,
							real: f?.realGear,
							age: f?.age,
						}),
						...(f?.imgURL
							? // His face is a photo: a silhouette in the uniform.
								{
									skin: SILHOUETTE,
									hair: SILHOUETTE,
									cut: "short" as const,
									silhouette: true,
								}
							: {
									skin: head?.skin ?? colors.skin,
									hair: colors.hair,
									cut: colors.cut,
									style: colors.style,
									// In the colors his face is drawn in, so a headband
									// is the same one from every side.
									profile: profileOf(f?.face, f?.colors ?? team?.colors),
								}),
						jerseyNumber: f?.jerseyNumber ?? p.jerseyNumber ?? "",
						name: p.name ?? "",
						lastName: lastNameOf(p.name),
						// NBA style: the team's name at home, the city on the road.
						wordmark:
							kit.chestText ??
							(p.team === 1 ? team?.name : team?.region) ??
							team?.abbrev ??
							"",
						head: head?.sprite,
						...(man ? { real: true as const } : {}),
						// His shorts as long as he wore them that season.
						hem: hemFor(p.pid, {
							season,
							picks: f?.gear,
							real: f?.realGear,
						}),
					});
					// Out hurt: in his street clothes - nothing of the uniform on
					// him.
					if (p.out) {
						const look = looks.get(p.pid)!;
						delete look.kitArt;
						delete look.crest;
						looks.set(p.pid, {
							...look,
							...casualClothes(p.pid),
							jerseyNumber: "",
							lastName: "",
							wordmark: "",
							street: true,
						});
					}
					// (A scene's own clothes on him - see authored.ts.)
					if (dress) {
						looks.set(p.pid, dress(p.pid, looks.get(p.pid)!));
					}
					const b = bodyOf(
						f?.hgt,
						f?.weight,
						man ? MESH_BUILD : undefined,
						physiqueOf(p.ratings),
					);
					// (In his street clothes made as cloth, a hand on his knee
					// rests on his trousers: see poses.ts Body.over.)
					bodies.set(
						p.pid,
						looks.get(p.pid)!.outfit?.street && STREET_ON
							? { ...b, over: b.H * STREET_THIGH }
							: b,
					);
					kept.set(p.pid, {
						made,
						look: looks.get(p.pid)!,
						body: bodies.get(p.pid)!,
					});
				}
				return { looks, bodies };
			},
		);
		l.looks = appearance.looks;
		l.bodies = appearance.bodies;
		// The officials, the coaches and the photographers, picked once a
		// game, and their heads drawn from their faces as they come. (And a
		// scene's own people - see authored.ts.)
		// (A title that can be won tonight: whoever hands the trophy over there
		// too, his head ready - see titleStage.ts.)
		const crew = crewOf([gid, season, gymOn, alone, of.title, left, bowlKey], () => [
			...withEnds(left, false, () =>
				crewFor(
					gid ?? 0,
					away,
					// (In its gym, the first squad's coach the team's own: him as he
					// is at its games.)
					gym ? { ...home, name: gym.name ?? home?.name } : home,
					barnDeckFor(bowlKey)
						? arenaSpecFor(host ?? home, bowlKey)
						: host ? arenaSpecFor(host) : undefined,
					season,
					gid !== undefined && isCollegeGid(gid),
				),
			).filter((m) => (alone ? onCourtAlone(m) : !gymOn || inGym(m))),
			...(sc?.cast ?? []),
			...(of.title ? [commissioner()] : []),
		]);
		everyCrew = crew;
		// (Not him, working the game: only up there.)
		l.crew = workingOf([crew], () =>
			crew.filter((m) => m.pid !== COMMISSIONER),
		);
		l.crewLooks = crewLooksOf([crew, crewVersion], () => {
			const out = new Map<number, CrewLook>();
			for (const m of crew) {
				const head = crewHeads.get(m.pid);
				const was = crewKept.get(m.pid);
				if (was && was.m === m && was.head === head) {
					out.set(m.pid, was.one);
					continue;
				}
				const c = headColors(m.face);
				out.set(m.pid, {
					look: {
						...m.dress,
						skin: head?.skin ?? c.skin,
						hair: c.hair,
						cut: c.cut,
						style: c.style,
						profile: profileOf(
							m.face,
							m.role === "coach" || m.role === "assistant"
								? (m.team === 0 ? away : home)?.colors
								: undefined,
						),
						jerseyNumber: "",
						name: "",
						lastName: "",
						wordmark: "",
						head: head?.sprite,
					},
					body: crewBody(m),
					// (Not there till his head is in: no bodies without one at the
					// back of a scene as it opens.)
					...(m.extra ? { extra: true as const, waiting: !head } : {}),
				});
				crewKept.set(m.pid, { m, head, one: out.get(m.pid)! });
			}
			return out;
		});
		// (Those of them a scene of its own has there - see authored.ts.)
		const crewAsked = sc?.crew;
		l.sceneCrew = sceneCrewOf([crew, crewAsked], () =>
			crewAsked ? crew.filter((m) => crewAsked(m.role)) : crew,
		);

		// HOW THE GAME LOOKS, for the game (see courtGame.ts CourtLook): the
		// home floor's colors and lines - a school's floor (or a practice
		// gym's - see CourtTeam.collegeFloor) the college lines, and its
		// color round the edges (see courtMarks.ts) -, each side's warm-up
		// top, each side's colors [road, home] for the lights at the
		// starting lineups, the practice gym.
		const homePad = floorHome?.colors?.[0] ?? DEFAULT_PAD;
		const lineStyle = !host && !site && !practiceGym && !of.arena?.own &&
			!home?.own && !home?.court && bowlKey === "college2" &&
			home?.region === "Wisconsin" && atKohl(home, schoolSid, season)
			? kohlLines : !host && !site && !practiceGym && !of.arena?.own &&
			!home?.own && !home?.court && bowlKey === "college3" &&
			home?.region === "Purdue" && atMackey(home, schoolSid, season)
			? mackeyLines : floorHome?.court;
		const lineInk = lineInkOf([lineStyle], () =>
			courtInkOf(lineStyle),
		);
		const collegeLines = !!home?.collegeFloor || schoolSid !== undefined;
		const apron: string =
			floorHome?.court?.apron ||
			(collegeLines
				? schoolCourtColors(floorHome?.colors)?.apron
				: undefined) ||
			homePad;
		const warmups = warmupsOf([kits], (): [string, string] => [
			shade(kits[0].jersey, -0.3),
			shade(kits[1].trim, -0.2),
		]);
		const college = typeof gid === "number" && isCollegeGid(gid);
		const champs = champsOf([away, home, crests, season, of.title], () => {
			const one = (side: Side): ChampsTeam => ({
				colors: (side === 0 ? away : home)?.colors,
				crest: crests[side],
				season,
				college,
			});
			const teams: [ChampsTeam, ChampsTeam] = [one(0), one(1)];
			// (Painted once it is wanted: one side's.)
			const walls: (PicCanvas | undefined)[] = [];
			return {
				teams,
				wall: (side: Side) =>
					(walls[side] ??= paintTitleWall(
						teams[side].colors,
						teams[side].crest,
						season,
					)),
			};
		});
		l.champs = champs.teams;
		l.titleWall = college ? champs.wall : undefined;
		l.trophyShape = of.trophy ?? (college ? PLAIN_PLAQUE : PLAIN_TROPHY);
		const teamColors = teamColorsOf([away, home], () =>
			[away, home].map((t): [string, string] => [
				t?.colors?.[0] ?? "#ffffff",
				t?.colors?.[1] ?? "#ffffff",
			]),
		);
		l.look.current = {
			homePad,
			lineInk,
			collegeLines,
			apron,
			warmups,
			teamColors,
			gym: gymVenue ?? (alone ? COURT_ALONE : undefined),
		};
		first = false;
	};

	// WHAT IS DONE ONCE SOMETHING CHANGED, in the order the page's
	// component had it: each picture loaded, handed in as it comes (the
	// same one again: nothing changed).
	const effects = () => {
		// The practice gym's room, fetched; and its logo up on its walls.
		const key = gymKey;
		onGymRoom.run([key], () => {
			if (key === undefined) {
				return;
			}
			let alive = true;
			void loadGymRoom().then((d) => {
				if (alive && d && d !== gymData) {
					gymData = d;
					touch();
				}
			});
			return () => {
				alive = false;
			};
		});
		const url = gymUrl;
		onGymLogo.run([key, url], () => {
			if (key === undefined || !url) {
				return;
			}
			let alive = true;
			void logoPicture(url, 256).then((pic) => {
				if (alive) {
					gymLogo = { url, pic };
					touch();
				}
			});
			return () => {
				alive = false;
			};
		});
		// Each side's uniform's own picture, once a game.
		onArts.run([gid], () => {
			const choices = kitSkinChoices(away, home, of.skinsNow);
			if (choices.every((ids) => ids.length === 0)) {
				arts = [];
				dirty = true;
				return;
			}
			let alive = true;
			void (async () => {
				const made = await kitArtsFor(choices, (ids) =>
					ask({ what: "jerseySkins", ids }),
				);
				if (alive) {
					arts = made;
					touch();
				}
			})();
			return () => {
				alive = false;
			};
		});
		const logos = [awayLogo, homeLogo] as const;
		onCrests.run(logos, () => {
			let alive = true;
			stillDue.add("logos");
			void Promise.all([logoPicture(logos[0]), logoPicture(logos[1])]).then(
				(made) => {
					stillDue.delete("logos");
					if (alive) {
						crests = [made[0], made[1]];
						touch();
					}
				},
			);
			return () => {
				alive = false;
			};
		});
		const ads = adURLs;
		onAds.run([ads], () => {
			const urls = ads ? ads.split("\n") : [];
			if (urls.length === 0) {
				return;
			}
			let alive = true;
			stillDue.add("ads");
			void picturesOf(urls, AD_PICTURE_PX).then((got) => {
				stillDue.delete("ads");
				if (alive) {
					adPictures = got;
					touch();
				}
			});
			return () => {
				alive = false;
			};
		});
		const sign = of.arena?.site ? undefined : of.arena?.named?.sign;
		const signEnd = sign ? of.arena?.named?.signEnd : undefined;
		onSign.run([sign, signEnd], () => {
			if (!sign) {
				signPicture = undefined;
				signEndPicture = undefined;
				return;
			}
			let alive = true;
			void picturesOf(signEnd ? [sign, signEnd] : [sign], SIGN_PX).then(
				(got) => {
					if (alive) {
						signPicture = got.get(sign);
						signEndPicture = signEnd ? got.get(signEnd) : undefined;
						touch();
					}
				},
			);
			return () => {
				alive = false;
			};
		});
		const lettered = boardFaces;
		onBoardFaces.run([lettered], () => {
			let alive = true;
			stillDue.add("lettering");
			void boardFacesIn(lettered.split(" ") as BoardFace[]).then(() => {
				stillDue.delete("lettering");
				if (alive) {
					facesIn = lettered;
					touch();
				}
			});
			return () => {
				alive = false;
			};
		});
		const indoorsNow = indoors;
		// (A crowd drawn plainly - see detail.ts: faces made for it only once
		// the step draws them, the ones already made used meanwhile.)
		const crowdNow = detailNow().crowd;
		onFans.run([indoorsNow, crowdNow], () => {
			// (No stands in a room - see Venue.room, gymGame.ts.)
			if (indoorsNow || !crowdNow) {
				return;
			}
			let alive = true;
			void crowdFaces().then((f) => {
				if (alive && f.length > 0 && f !== fans) {
					fans = f;
					touch();
				}
			});
			return () => {
				alive = false;
			};
		});
		const unhungNow = indoors || alone;
		onBannerLogos.run([gid, unhungNow], () => {
			if (unhungNow) {
				return;
			}
			const building = barnBannerLooks(of.arena, bowlKey, schoolSideSid(home), of.season);
			const urls = [
				...new Set(
					[
						...(building?.titleLooks ?? []).map((t) => t.imgURL),
						...bannerLogoURLs(building, home?.imgURL),
					].filter((u): u is string => u !== undefined),
				),
			];
			if (urls.length === 0 && !building?.bannerStyle) {
				return;
			}
			let alive = true;
			void Promise.all([
				Promise.all(urls.map((u) => logoPicture(u))),
				loadBannerFonts(building?.bannerStyle),
				bannersWantTrophy(building?.bannerStyle)
					? ask({ what: "leagueTrophy" })
							.then((trophyURL) =>
								trophyURL ? logoPicture(trophyURL, TROPHY_PX) : undefined,
							)
							.catch(() => undefined)
					: undefined,
			]).then(([pics, , trophy]) => {
				if (alive) {
					const got = new Map<string, PicCanvas>();
					urls.forEach((u, i) => {
						const pic = pics[i];
						if (pic) {
							got.set(u, pic);
						}
					});
					if (trophy) {
						got.set(LEAGUE_TROPHY, trophy);
					}
					bannerLogos = got;
					touch();
				}
			});
			return () => {
				alive = false;
			};
		});
		const bk = bowlKey;
		onBowl.run([bk, indoorsNow], () => {
			say({
				k: "building",
				building: gpuHere() && !indoorsNow && !alone ? { key: bk } : undefined,
			});
			if (!gpuHere() || indoorsNow) {
				return;
			}
			let alive = true;
			const from = performance.now();
			void loadBowl(bk).then((b) => {
				logLine(
					b
						? `the building in after ${((performance.now() - from) / 1000).toFixed(1)} s`
						: "the building not to be had",
				);
				if (alive && b !== bowlData) {
					bowlData = b;
					touch();
				}
				if (alive && !b) {
					bowlNone = bk;
					touch();
				}
			});
			return () => {
				alive = false;
			};
		});
		// The players' body (see meshBody.ts).
		onMesh.run([mesh], () => {
			if (mesh !== "loading") {
				return;
			}
			let alive = true;
			let timer: ReturnType<typeof setTimeout> | undefined;
			const ofNow = { roster, season };
			loadMesh().then(
				() => {
					// (The body made ready for each length of shorts on the floor
					// tonight, in each cut of shoe - each a few ms, see
					// meshBody.ts meshLocals - a task at a time, before the first
					// frame that would make them all.)
					const hems = [
						...new Set(
							ofNow.roster.map((p) => hemFor(p.pid, { season: ofNow.season })),
						),
					];
					const sets: [number, ShoeShape, boolean][] = hems.flatMap((hem) =>
						(["mid", "low", "high"] as const).map((shoe) => [hem, shoe, false]),
					);
					// (And the officials' and the coaches' clothes made as cloth:
					// see staffWear.ts.)
					if (STAFF_ON) {
						sets.push([HEM_TODAY, "mid", true]);
					}
					const next = () => {
						if (!alive) {
							return;
						}
						const set = sets.pop();
						if (set === undefined) {
							mesh = "ok";
							touch();
							return;
						}
						const [hem, shoe, cloth] = set;
						meshLocals(
							hem,
							cloth ? 1 : shortsFlareFor(hem),
							false,
							shoe,
							cloth,
						);
						timer = setTimeout(next, 0);
					};
					next();
				},
				() => {
					if (alive) {
						mesh = "failed";
						touch();
					}
				},
			);
			return () => {
				alive = false;
				clearTimeout(timer);
			};
		});
		onMeshSaid.run([mesh], () => {
			logLine(`players' body ${mesh}`);
		});
		// Drawn as men: each face for his head too, for the heads drawn
		// before (see faces.ts).
		onTex.run([real, facesVersion], () => {
			if (!real || !MESH_HEAD) {
				return;
			}
			let alive = true;
			const heads = l.heads;
			const faces = l.faces;
			void (async () => {
				for (const [pid, head] of heads) {
					const sprite = head.sprite;
					const f = faces.get(pid);
					if (!sprite || sprite.tex || !f?.face) {
						continue;
					}
					const team = roster.find((p) => p.pid === pid)?.team;
					try {
						const tex = await loadFaceTex(
							f.face,
							f.colors ?? (team === 0 ? away?.colors : home?.colors),
						);
						if (!alive) {
							return;
						}
						if (heads.get(pid) === head) {
							heads.set(pid, { ...head, sprite: { ...sprite, tex } });
							texVersion += 1;
							touch();
						}
					} catch {
						// (A face that will not draw: a plain head on him.)
					}
				}
			})();
			return () => {
				alive = false;
			};
		});
		// The crew's heads, one at a time, each a task of its own: all of
		// them at once held up the first frames of the game. (A scene of its
		// own: only those in it - see authored.ts.)
		// (Whoever hands a trophy over too: his the same.)
		const crew = everyCrew;
		onCrew.run([crew], () => {
			let alive = true;
			crewHeads = new Map();
			const heads = crewHeads;
			const sc = scene.current;
			const roles = sc?.crew;
			const cast = new Set((sc?.cast ?? []).map((m) => m.pid));
			const there = roles
				? crew.filter((m) => cast.has(m.pid) || roles(m.role))
				: crew;
			// (Those a scene is about first - see authored.ts leads; in a game,
			// those the picture goes in close on: the officials, the coaches,
			// the sideline reporter - then the rest of them, each lot's faces on
			// once it is in, not all of them blank till the last photographer's
			// is.)
			const leads = sc?.leads;
			const lead = (m: CrewMember) => !!leads?.(m.pid);
			const turn = (m: CrewMember) =>
				sc
					? leads && !lead(m)
						? 1
						: 0
					: m.role === "ref"
						? 0
						: m.role === "coach" || m.pid === COMMISSIONER
							? 1
							: m.role === "staff"
								? 2
								: 3;
			const wanted = there.toSorted((a, b) => turn(a) - turn(b));
			const signal = life.signal;
			const sides = [away, home];
			// (The officials and the coaches drawn with the players - see
			// menSet; the rest a set of their own.)
			const withMen = (m: CrewMember) =>
				leads
					? lead(m)
					: m.role === "ref" ||
						m.role === "coach" ||
						m.role === "assistant" ||
						m.pid === COMMISSIONER;
			// (As the players': see above.)
			const deep = headsWith(!!sc);
			const rest = headSet("the crew round the floor", () => touch());
			// (And the people at the back of a scene of its own - see crew.ts
			// CrewMember `extra`.)
			const back = headSet("the people at the back", () => touch(), true);
			const setOf = (m: CrewMember) =>
				withMen(m) ? menSet : m.extra ? back : rest;
			officialsLeft = wanted.filter(withMen).length;
			menAsked();
			const colorsOf = (m: CrewMember) =>
				m.role === "coach" || m.role === "assistant"
					? sides[m.team === 0 ? 0 : 1]?.colors
					: undefined;
			const load = (m: CrewMember) =>
				loadHead(
					m.face,
					colorsOf(m),
					false,
					false,
					deep,
					// (The officials on the floor with the starters - and
					// those a scene is about -, the coaches with the
					// benches; the rest of the crew after them.)
					m.role === "ref" || lead(m) ? 0 : withMen(m) ? 1 : 2,
					signal,
					setOf(m),
				);
			// (A game's all asked for at once: those on the device already are
			// read back in one go, nothing to paint for them - see faces.ts
			// castFor -, and the rest wait their turns there.)
			const asked = typeof deep === "string" ? wanted.map(load) : undefined;
			void (async () => {
				for (const [k, m] of wanted.entries()) {
					if (!alive) {
						return;
					}
					heads.set(m.pid, await (asked?.[k] ?? load(m)));
					if (withMen(m)) {
						officialsLeft -= 1;
						menAsked();
					}
					// (A scene of its own: each face on as soon as it is drawn -
					// the commissioner at the podium first, not a blank head till
					// the last photographer's is in.)
					if (alive && (sc || turn(wanted[k + 1] ?? m) > turn(m))) {
						crewVersion += 1;
						touch();
					}
					await new Promise((resolve) => setTimeout(resolve, 0));
				}
				if (alive) {
					rest.asked();
					back.asked();
					crewVersion += 1;
					touch();
					sc?.onCast?.();
				}
			})();
			return () => {
				alive = false;
			};
		});
	};

	// WHAT THE PAGE IS TOLD: how many of the men's heads are in (for its
	// log - see Court3D's long render).
	const tell = () => {
		const n = l.heads.size;
		if (n !== headsSaid) {
			headsSaid = n;
			say({ k: "heads", n });
		}
	};

	return l;
};
