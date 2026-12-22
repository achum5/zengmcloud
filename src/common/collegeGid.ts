// College game ids are season * 100000 + n; pro ids never get near. Both
// live in the games store; a season's college games come after its pro ones
// by gid, which is how pro code reads only its own (db/merged/games.ts).
// (In a file of its own: the 3D game's builders ask only this of college.)
export const COLLEGE_GID_MIN = 10_000_000;
export const isCollegeGid = (gid: number) => gid >= COLLEGE_GID_MIN;
