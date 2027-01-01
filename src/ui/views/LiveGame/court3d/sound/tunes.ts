// WHAT THE ROOM PLAYS AND CHANTS (see music.ts for when), named: all the page's
// own sound needs of it.
export type MusicKind =
	| "musicBreak"
	| "musicDead"
	| "musicOffense"
	| "musicDefense"
	// The hit after a big home basket.
	| "musicSting"
	// And what the crowd takes up by itself: the star at the line, a shot
	// that hit nothing, the defense late in a close one.
	| "chantMvp"
	| "chantAir"
	| "chantDefense";
export const MUSIC_KINDS: MusicKind[] = [
	"musicBreak",
	"musicDead",
	"musicOffense",
	"musicDefense",
	"musicSting",
	"chantMvp",
	"chantAir",
	"chantDefense",
];
// (Out of the stands, not the building's speakers.)
export const CHANTS: ReadonlySet<MusicKind> = new Set<MusicKind>([
	"chantMvp",
	"chantAir",
	"chantDefense",
]);
export type MusicLevels = Record<MusicKind, number>;
export const noMusic = (): MusicLevels => ({
	musicBreak: 0,
	musicDead: 0,
	musicOffense: 0,
	musicDefense: 0,
	musicSting: 0,
	chantMvp: 0,
	chantAir: 0,
	chantDefense: 0,
});
