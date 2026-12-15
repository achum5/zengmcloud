// DEFENDING A MAN STILL UP THE FLOOR, as NBA defenders did: while the
// offense comes up the floor, each defender waits on his man where real
// ones were - how far from the rim, given how far out his man and the ball
// are - rather than up on him full court and run by. (The director's own
// rule had him 5-8 ft nearer his man than NBA men in transition: an arm's
// length off the man with it 40 ft out, where they sat 16 ft back.)
//
// Fitted on 75 SportVU games of 2015-16 (the 6 the 3D game is measured
// against held out): every tenth from a change of possession until the
// half court was set, 1 s on and later, each defender with the man he had
// once it was set; 2.2 million rows. The man on the ball and the four off
// it apart - and by how long since the ball changed hands: the same man
// and ball 75 ft out, the four off the ball were a median 59 ft from the
// rim in the second after, 51 the next, 43, then 38 - on their way back.
// (Without it, a man waited where NBA men had only been passing through in
// the first seconds: stood 55 ft out on an inbound three seconds on, where
// NBA men were at 43 and still going back - then the ball came, and off he
// went again, three times as often as NBA defenders did.)

// (Planes: how long since the ball changed hands (s) - since the team with
// it now first had it - from each of these to the next; rows: how far the
// man is from the rim (ft); columns: how far the ball is.)
export const TRANS_D_SINCE = [1, 2, 3, 4, 5, 7, 15];
export const TRANS_D_MAN = [25, 30, 35, 40, 45, 50, 60, 70, 85, 100];
export const TRANS_D_BALL = [0, 25, 40, 55, 70, 90, 120];
// TRANS_D_OFF[since][man][ball][q], TRANS_D_ON[since][man][q]: how far from
// the rim the defender is (ft) - the 10th, 25th, 50th, 75th, 90th
// percentiles. (A cell of fewer than 100 rows takes the nearest ball column
// of its row - or, a whole row short, the nearest plane's.)
// prettier-ignore
export const TRANS_D_OFF: number[][][][] = [
	[
		[[12.8,15.8,22.3,29.4,41.7],[13.8,17.7,20.1,23.0,30.1],[15.3,18.4,21.1,25.1,29.4],[18.2,21.0,25.0,29.6,36.8],[17.7,19.9,24.7,31.5,43.6],[17.7,19.9,24.7,31.5,43.6]],
		[[11.7,16.4,23.0,30.5,40.3],[18.2,20.1,22.6,28.4,39.3],[18.1,20.3,25.0,29.7,36.9],[21.7,25.1,29.0,33.7,41.3],[21.4,25.4,30.3,37.1,46.8],[21.4,25.4,30.3,37.1,46.8]],
		[[17.1,21.7,27.3,36.3,49.2],[17.1,21.7,27.3,36.3,49.2],[20.6,23.7,28.9,33.7,41.0],[23.8,27.7,31.7,36.2,43.7],[24.2,28.5,33.4,39.9,49.9],[24.2,28.5,33.4,39.9,49.9]],
		[[18.5,25.9,33.5,44.0,53.0],[18.5,25.9,33.5,44.0,53.0],[22.3,27.1,33.1,39.5,48.7],[27.0,30.8,34.9,39.4,46.8],[27.7,31.9,36.9,43.4,53.3],[27.6,31.1,33.9,39.5,53.5]],
		[[22.7,29.5,38.2,48.5,56.9],[22.7,29.5,38.2,48.5,56.9],[25.5,31.0,37.1,44.0,53.2],[28.8,33.6,38.4,43.6,51.0],[30.8,35.2,40.2,46.7,56.3],[25.8,32.1,37.5,47.4,63.3]],
		[[24.4,32.0,43.7,51.9,61.8],[24.4,32.0,43.7,51.9,61.8],[29.6,35.2,43.9,52.9,62.0],[31.9,37.2,43.8,50.8,58.4],[34.0,39.4,45.4,52.5,61.4],[34.1,38.4,45.2,52.2,59.0]],
		[[28.7,38.5,50.3,61.4,73.6],[28.7,38.5,50.3,61.4,73.6],[33.4,41.6,53.4,62.1,68.9],[34.9,41.4,50.6,59.3,67.8],[37.7,43.9,52.1,60.2,67.5],[35.1,43.4,52.3,60.0,66.8]],
		[[23.8,44.0,62.0,69.7,78.1],[23.8,44.0,62.0,69.7,78.1],[35.6,49.0,61.6,70.1,77.2],[36.6,45.1,57.6,68.5,75.7],[40.9,48.4,58.9,68.9,76.7],[38.5,47.3,58.5,69.1,75.5]],
		[[31.8,40.9,53.3,67.4,77.2],[31.8,40.9,53.3,67.4,77.2],[31.8,40.9,53.3,67.4,77.2],[31.8,40.9,53.3,67.4,77.2],[36.6,45.7,58.0,68.3,77.3],[41.9,51.6,63.7,72.5,79.0]],
	],
	[
		[[10.0,14.4,18.6,27.0,37.7],[14.9,17.3,20.5,25.2,31.2],[17.3,19.5,22.4,26.0,31.9],[17.9,20.5,23.6,27.6,34.7],[17.9,20.5,24.2,29.9,38.6],[17.9,20.5,24.2,29.9,38.6]],
		[[13.9,17.6,23.6,31.8,43.2],[17.1,20.5,23.9,28.7,36.9],[19.7,22.6,25.7,29.5,35.4],[20.8,23.6,26.8,31.0,37.8],[20.6,23.6,27.6,33.1,41.3],[20.6,23.6,27.6,33.1,41.3]],
		[[13.8,19.0,27.5,36.3,48.3],[19.6,23.4,27.9,33.9,43.8],[21.8,25.2,29.1,33.2,39.1],[22.7,26.2,30.2,34.5,41.1],[23.3,27.1,31.3,36.4,44.4],[23.3,27.1,31.3,36.4,44.4]],
		[[17.6,22.4,31.8,40.0,47.8],[21.0,25.2,31.6,39.1,49.3],[23.2,27.1,32.1,37.0,43.8],[24.8,29.0,33.5,38.3,44.7],[26.2,30.2,34.5,39.6,47.7],[23.8,28.7,34.8,38.8,44.7]],
		[[20.0,28.3,36.0,45.2,52.4],[22.5,27.9,35.4,43.6,52.3],[24.9,29.1,34.9,41.0,49.1],[26.5,31.1,36.4,41.9,48.0],[28.1,32.6,37.8,43.5,51.0],[27.0,32.7,36.9,42.6,48.8]],
		[[14.5,30.4,42.1,52.5,64.5],[25.0,31.6,40.6,48.7,56.0],[26.5,31.7,39.1,47.0,55.6],[28.6,33.7,40.1,46.9,53.2],[30.8,36.0,42.4,49.3,55.7],[30.3,35.2,43.1,51.0,55.3]],
		[[12.6,21.1,42.5,54.9,61.9],[24.9,34.8,45.4,54.7,62.7],[28.0,34.7,44.4,54.1,62.0],[29.9,36.2,44.2,52.8,60.2],[33.3,39.4,47.3,55.1,61.8],[32.3,38.4,47.8,56.2,63.1]],
		[[27.4,39.5,52.9,65.8,76.0],[27.4,39.5,52.9,65.8,76.0],[29.2,36.8,49.3,60.8,70.1],[28.5,35.9,46.3,57.1,66.6],[34.1,41.2,50.7,61.3,72.2],[35.9,42.2,52.0,61.5,70.6]],
		[[32.5,39.8,48.9,57.9,68.4],[32.5,39.8,48.9,57.9,68.4],[32.5,39.8,48.9,57.9,68.4],[32.5,39.8,48.9,57.9,68.4],[33.4,40.8,50.8,59.1,67.5],[35.0,46.9,53.9,66.3,76.9]],
	],
	[
		[[11.5,14.6,18.7,24.1,32.9],[14.7,17.1,20.0,23.1,27.3],[16.5,18.7,21.3,24.6,29.2],[17.0,19.2,22.0,25.2,29.7],[17.9,19.8,22.9,26.6,33.7],[17.9,19.8,22.9,26.6,33.7]],
		[[13.6,17.8,22.4,28.8,37.6],[16.5,19.5,22.8,26.5,32.1],[18.5,21.2,24.6,28.1,32.4],[19.2,22.2,25.3,28.9,33.6],[19.8,22.9,26.0,29.9,36.0],[19.8,22.9,26.0,29.9,36.0]],
		[[15.7,20.3,25.6,32.6,41.3],[18.1,21.5,25.4,29.9,37.0],[20.1,23.3,27.2,31.2,35.5],[21.3,24.5,28.4,32.5,37.1],[22.1,25.4,29.0,33.0,38.0],[22.1,25.4,29.0,33.0,38.0]],
		[[15.7,21.1,28.4,35.2,43.5],[19.1,23.1,27.7,33.2,40.3],[21.1,25.0,29.3,33.9,38.5],[23.2,26.7,31.0,35.4,40.3],[24.0,27.4,31.7,36.6,41.5],[24.0,27.4,31.7,36.6,41.5]],
		[[16.1,22.3,31.3,38.5,45.6],[20.0,24.4,30.1,36.7,43.7],[21.8,26.1,31.1,36.4,41.9],[24.2,28.5,33.4,38.3,43.3],[25.3,29.4,34.4,39.9,44.9],[28.3,31.4,34.7,42.1,45.1]],
		[[15.3,22.0,32.8,44.0,53.2],[20.4,26.1,33.2,41.5,48.9],[22.4,27.2,33.5,40.6,47.7],[24.5,29.6,35.6,41.7,47.8],[27.7,32.6,38.6,44.7,50.5],[26.1,31.9,36.8,45.1,48.8]],
		[[15.8,25.7,35.9,49.7,63.0],[20.4,26.5,35.6,46.2,55.9],[23.3,28.6,35.8,44.9,54.1],[23.1,29.1,36.5,44.6,53.5],[28.6,34.1,41.4,49.6,58.2],[25.6,35.8,42.2,48.6,55.8]],
		[[21.1,29.8,41.2,59.8,77.7],[22.6,28.2,38.7,57.0,67.5],[24.5,30.7,37.7,47.9,58.4],[25.2,30.9,38.2,47.0,57.8],[28.3,35.2,43.2,54.4,69.1],[29.9,36.6,45.2,50.1,61.8]],
		[[28.1,33.9,42.6,51.0,62.3],[28.1,33.9,42.6,51.0,62.3],[28.1,33.9,42.6,51.0,62.3],[28.1,33.9,42.6,51.0,62.3],[28.4,34.6,43.8,52.0,65.0],[25.8,34.1,44.9,53.5,65.2]],
	],
	[
		[[11.2,14.4,17.9,21.9,29.3],[14.0,16.5,19.2,21.8,25.0],[15.9,18.0,20.4,22.8,25.5],[16.5,18.5,20.8,23.2,26.0],[16.9,18.9,21.3,23.9,27.8],[16.9,18.9,21.3,23.9,27.8]],
		[[12.3,16.5,20.2,24.6,31.7],[15.5,18.5,21.5,24.5,27.7],[17.6,20.3,23.1,26.0,28.9],[18.5,20.8,23.7,26.8,29.8],[18.4,21.1,24.1,27.6,31.1],[18.4,21.1,24.1,27.6,31.1]],
		[[12.8,17.2,21.7,26.8,32.2],[16.3,19.6,23.2,26.7,30.4],[18.5,21.6,25.0,28.4,31.6],[20.0,22.9,26.2,29.7,32.8],[20.2,23.0,26.8,31.1,35.0],[20.2,23.0,26.8,31.1,35.0]],
		[[12.5,18.2,23.4,29.8,36.0],[17.0,20.5,24.8,29.3,34.1],[18.7,22.4,26.4,30.5,34.7],[21.1,24.6,28.3,32.4,36.2],[22.0,25.3,29.7,34.4,39.0],[22.0,25.3,29.7,34.4,39.0]],
		[[13.0,18.4,25.4,34.0,41.7],[17.1,21.1,26.0,31.7,37.9],[18.7,22.6,27.4,32.2,37.7],[21.1,25.4,30.2,35.1,39.8],[23.6,26.8,32.3,37.3,42.6],[23.6,26.8,32.3,37.3,42.6]],
		[[12.7,17.0,25.4,35.5,47.0],[17.7,21.7,26.8,33.9,42.0],[18.8,22.9,28.1,33.6,40.0],[20.3,25.4,30.9,37.1,43.7],[24.1,28.6,34.9,42.4,51.5],[27.3,29.6,31.8,39.7,43.5]],
		[[10.6,17.5,29.1,42.6,53.2],[18.3,22.9,28.6,37.0,48.8],[20.1,24.5,30.0,36.9,46.4],[20.5,25.7,31.7,38.9,49.3],[24.2,29.4,36.6,47.0,59.7],[17.1,20.2,31.4,40.2,45.0]],
		[[15.9,22.9,29.5,41.4,62.4],[15.9,22.9,29.5,41.4,62.4],[21.4,26.9,33.4,42.8,59.2],[22.1,27.0,33.8,42.1,56.4],[24.3,30.3,38.1,50.8,67.6],[23.3,32.6,38.5,44.8,62.6]],
		[[23.1,29.4,36.4,52.6,75.4],[23.1,29.4,36.4,52.6,75.4],[23.1,29.4,36.4,52.6,75.4],[23.1,29.4,36.4,52.6,75.4],[23.1,29.5,38.8,49.4,65.1],[26.8,32.5,39.9,43.6,46.1]],
	],
	[
		[[10.1,13.7,17.3,21.0,26.1],[13.8,16.1,18.7,21.1,23.7],[15.2,17.2,19.3,21.4,23.5],[15.7,17.5,19.6,21.8,24.1],[15.9,18.0,19.8,22.3,25.6],[15.9,18.0,19.8,22.3,25.6]],
		[[11.0,14.7,18.3,21.8,25.7],[14.6,17.4,20.4,23.3,25.9],[15.8,18.5,21.3,24.0,26.6],[17.2,19.7,22.3,25.0,27.5],[18.2,20.4,23.3,26.4,29.6],[18.2,20.4,23.3,26.4,29.6]],
		[[10.3,14.8,19.4,23.9,28.4],[15.2,18.2,21.5,24.8,28.3],[16.0,19.2,22.5,26.0,29.4],[17.9,21.3,24.6,28.0,30.9],[19.4,22.2,25.8,29.9,33.9],[19.4,22.2,25.8,29.9,33.9]],
		[[10.2,14.7,20.4,26.0,32.1],[15.4,18.7,22.3,26.2,30.3],[16.3,19.6,23.4,27.7,31.9],[18.0,21.7,26.0,30.5,34.8],[19.7,23.6,28.2,33.8,41.7],[19.7,23.6,28.2,33.8,41.7]],
		[[10.6,14.6,20.2,29.3,36.7],[15.6,18.9,22.9,27.3,33.0],[16.5,19.8,24.0,28.6,33.4],[18.1,22.1,26.6,32.3,37.8],[18.8,24.0,29.2,36.1,45.4],[18.8,24.0,29.2,36.1,45.4]],
		[[8.5,13.4,20.5,27.2,38.8],[15.4,19.1,23.7,29.3,38.0],[17.1,20.6,25.2,30.7,37.3],[18.0,21.9,27.0,33.5,41.4],[19.8,24.6,30.6,38.3,51.8],[15.1,18.4,27.2,29.2,31.1]],
		[[6.1,9.6,17.5,31.1,45.4],[15.4,19.2,25.0,33.5,48.3],[18.3,22.4,27.9,36.1,47.9],[18.2,21.8,28.1,35.0,46.3],[20.5,24.9,33.7,48.6,66.3],[20.5,24.9,33.7,48.6,66.3]],
		[[5.5,11.6,33.9,52.3,58.2],[12.0,16.2,21.9,50.6,60.2],[18.4,23.4,33.1,48.4,66.3],[18.2,22.8,30.2,41.4,59.4],[21.0,26.9,35.5,48.7,73.5],[17.8,25.5,35.7,39.8,71.8]],
		[[17.7,24.5,34.6,47.2,77.8],[17.7,24.5,34.6,47.2,77.8],[17.7,24.5,34.6,47.2,77.8],[17.7,24.5,34.6,47.2,77.8],[17.7,24.5,34.6,47.2,77.8],[17.7,24.5,34.6,47.2,77.8]],
	],
	[
		[[9.7,13.7,17.0,20.7,26.7],[14.0,16.0,18.3,20.6,22.9],[14.3,16.2,18.4,20.5,22.4],[15.2,16.9,18.9,20.8,22.9],[14.4,16.0,18.7,21.0,22.6],[14.4,16.0,18.7,21.0,22.6]],
		[[9.4,14.0,17.7,21.1,25.7],[14.6,17.3,20.4,23.4,26.3],[14.5,16.8,19.8,22.6,25.5],[15.8,18.1,21.0,23.3,25.7],[15.4,18.9,21.7,23.5,25.9],[15.4,18.9,21.7,23.5,25.9]],
		[[9.3,13.5,17.9,23.3,27.8],[15.0,18.3,21.8,25.4,29.2],[15.2,17.7,21.2,24.8,28.7],[16.0,17.7,22.7,25.2,28.1],[14.8,19.1,23.2,26.3,28.3],[14.8,19.1,23.2,26.3,28.3]],
		[[8.0,12.2,18.6,25.5,32.3],[15.0,18.3,22.1,26.7,32.6],[15.4,18.5,22.2,27.0,31.5],[16.6,18.7,23.0,27.2,32.8],[15.9,19.2,24.3,27.0,29.5],[15.9,19.2,24.3,27.0,29.5]],
		[[7.8,10.9,17.6,24.5,38.6],[14.6,18.0,22.6,27.1,35.9],[15.5,18.8,23.0,28.2,34.9],[16.9,18.9,22.2,29.9,35.2],[17.8,21.1,25.6,26.9,28.2],[17.8,21.1,25.6,26.9,28.2]],
		[[7.4,10.9,17.5,29.5,42.7],[14.8,17.5,23.9,33.1,43.1],[15.8,19.6,23.6,29.9,41.8],[15.5,19.1,24.0,30.2,39.5],[18.5,23.8,26.9,30.2,63.2],[18.5,23.8,26.9,30.2,63.2]],
		[[16.8,19.5,23.7,31.3,51.1],[16.8,19.5,23.7,31.3,51.1],[16.8,19.5,23.7,31.3,51.1],[15.2,19.6,24.9,31.6,39.7],[14.8,20.0,25.2,42.5,68.4],[14.8,20.0,25.2,42.5,68.4]],
		[[15.5,18.4,24.5,34.8,66.7],[15.5,18.4,24.5,34.8,66.7],[15.5,18.4,24.5,34.8,66.7],[15.5,18.4,24.5,34.8,66.7],[17.8,21.1,30.7,43.9,78.2],[17.8,21.1,30.7,43.9,78.2]],
		[[16.4,17.5,25.6,33.2,35.9],[16.4,17.5,25.6,33.2,35.9],[16.4,17.5,25.6,33.2,35.9],[16.4,17.5,25.6,33.2,35.9],[16.4,17.5,25.6,33.2,35.9],[16.4,17.5,25.6,33.2,35.9]],
	],
];
// prettier-ignore
export const TRANS_D_ON: number[][][] = [
	[[15.8,19.3,21.4,32.1,47.2],[17.7,22.3,25.5,36.4,50.2],[23.6,26.1,28.6,32.2,37.3],[25.5,28.0,31.2,35.2,41.6],[26.5,30.3,35.0,41.4,48.7],[29.9,34.4,40.7,48.0,57.9],[33.6,38.9,46.1,54.4,63.0],[38.5,45.7,55.9,67.1,75.1],[41.1,49.7,62.5,70.7,76.8]],
	[[16.6,18.5,21.3,25.4,37.9],[19.3,21.9,24.6,28.2,36.5],[22.5,24.9,27.7,31.5,39.0],[24.1,26.9,30.7,35.3,43.0],[25.8,29.1,33.2,38.1,45.0],[27.9,31.9,36.8,42.6,49.3],[30.4,35.5,41.5,48.4,55.3],[34.2,40.0,48.1,57.9,67.7],[34.9,43.0,54.7,63.6,74.9]],
	[[16.5,18.9,20.9,22.9,27.1],[19.5,21.9,23.8,26.2,29.8],[21.5,24.2,26.6,29.2,32.6],[23.1,26.1,29.0,32.2,35.8],[24.2,27.8,31.2,35.0,39.2],[25.9,30.1,34.5,39.4,44.6],[28.4,33.1,38.3,44.4,50.9],[32.1,37.1,45.2,55.1,66.3],[29.6,35.9,47.5,64.4,77.2]],
	[[17.0,19.1,20.8,22.5,24.7],[19.6,22.0,23.8,25.7,27.6],[21.2,24.1,26.4,28.7,30.9],[22.5,25.8,28.6,31.2,33.8],[24.2,27.5,30.6,33.9,37.2],[25.5,29.0,33.1,37.6,42.3],[28.1,32.0,36.9,43.3,50.5],[31.2,36.3,44.1,55.9,67.5],[22.9,29.6,40.7,57.0,72.9]],
	[[16.9,19.1,21.0,22.7,24.5],[19.7,22.2,24.2,26.2,28.1],[22.8,24.8,26.8,29.0,31.2],[24.2,26.4,28.7,31.6,34.5],[25.1,27.4,30.3,34.2,37.9],[26.2,29.1,33.0,38.0,42.8],[27.5,31.5,37.1,44.2,52.9],[27.4,33.2,40.0,53.9,67.6],[17.8,21.1,33.3,42.1,75.9]],
	[[17.3,19.3,21.2,23.2,25.0],[19.3,22.2,24.4,26.7,29.0],[23.6,25.4,27.5,30.1,32.7],[24.9,26.7,29.3,32.9,35.8],[25.4,27.6,30.9,35.1,38.8],[25.5,28.1,33.0,37.9,44.3],[25.5,29.2,35.0,41.6,51.7],[27.0,33.5,41.3,57.8,67.9],[17.8,21.1,33.3,42.1,75.9]],
];

// TRANS_D_ANGLE[man]: where round the rim he is, as an angle from the line
// down the middle of the floor: off the ball, this much of his man's plus
// this much of the way on toward the ball's; on it, this much of his man's.
// prettier-ignore
export const TRANS_D_ANGLE: number[][] = [
	[0.891,0.088,0.907],
	[0.887,0.103,0.932],
	[0.85,0.092,0.941],
	[0.81,0.082,0.926],
	[0.774,0.074,0.891],
	[0.74,0.067,0.828],
	[0.666,0.026,0.736],
	[0.629,0.002,0.697],
	[0.46,-0.059,0.67],
];

// (Within a row or a column, between the middles of two of them; past the
// first or last middle, the first or last.)
// (Written to atI0, atI1 - the two either side - and atU, how far from the
// one to the other: nothing made for it, asked of every defender up the
// floor every step.)
let atI0 = 0;
let atI1 = 0;
let atU = 0;
const midOf = (edges: number[], i: number) => (edges[i]! + edges[i + 1]!) / 2;
const at = (edges: number[], v: number): void => {
	const n = edges.length - 1;
	if (v <= midOf(edges, 0)) {
		atI0 = 0;
		atI1 = 0;
		atU = 0;
		return;
	}
	if (v >= midOf(edges, n - 1)) {
		atI0 = n - 1;
		atI1 = n - 1;
		atU = 0;
		return;
	}
	let i = 0;
	while (v > midOf(edges, i + 1)) {
		i++;
	}
	atI0 = i;
	atI1 = i + 1;
	atU = (v - midOf(edges, i)) / (midOf(edges, i + 1) - midOf(edges, i));
};

// (His own draw `q` (0-1) among the five percentiles.)
const QS = [0.1, 0.25, 0.5, 0.75, 0.9];
const atQ = (row: number[], q: number): number => {
	if (q <= QS[0]!) {
		return row[0]!;
	}
	for (let k = 1; k < QS.length; k++) {
		if (q <= QS[k]!) {
			const u = (q - QS[k - 1]!) / (QS[k]! - QS[k - 1]!);
			return row[k - 1]! + (row[k]! - row[k - 1]!) * u;
		}
	}
	return row.at(-1)!;
};

// (Below the 10th percentile, in proportion to it: a man already that far
// back is that share of it from the rim, wherever the 10th goes.)
const atQLow = (row: number[], q: number): number =>
	q < QS[0]! ? (row[0]! * Math.max(0, q)) / QS[0]! : atQ(row, q);

// (Where a man `r` feet from the rim stands among them: the inverse of
// atQLow.)
const qAt = (row: number[], r: number): number => {
	if (r <= row[0]!) {
		return row[0]! > 1e-6 ? (QS[0]! * Math.max(0, r)) / row[0]! : QS[0]!;
	}
	for (let k = 1; k < QS.length; k++) {
		if (r <= row[k]!) {
			const span = row[k]! - row[k - 1]!;
			const u = span > 1e-6 ? (r - row[k - 1]!) / span : 1;
			return QS[k - 1]! + (QS[k]! - QS[k - 1]!) * u;
		}
	}
	return 1;
};

// (The five percentiles at a man `dm` and the ball `db` feet from the rim,
// `since` seconds after the ball changed hands, between the cells either
// side.)
// (Into the one row kept for it - read straight off, before it is asked
// again.)
const ROW: number[] = QS.map(() => 0);
const rowAt = (
	dm: number,
	db: number,
	onBall: boolean,
	since: number,
): number[] => {
	at(TRANS_D_SINCE, since);
	const s0 = atI0;
	const s1 = atI1;
	const v = atU;
	at(TRANS_D_MAN, dm);
	const i0 = atI0;
	const i1 = atI1;
	const u = atU;
	at(TRANS_D_BALL, db);
	const k0 = atI0;
	const k1 = atI1;
	const w = atU;
	for (let j = 0; j < QS.length; j++) {
		if (onBall) {
			const c0 =
				TRANS_D_ON[s0]![i0]![j]! * (1 - u) + TRANS_D_ON[s0]![i1]![j]! * u;
			const c1 =
				TRANS_D_ON[s1]![i0]![j]! * (1 - u) + TRANS_D_ON[s1]![i1]![j]! * u;
			ROW[j] = c0 * (1 - v) + c1 * v;
		} else {
			const a = TRANS_D_OFF[s0]!;
			const b = TRANS_D_OFF[s1]!;
			const c0 =
				(a[i0]![k0]![j]! * (1 - w) + a[i0]![k1]![j]! * w) * (1 - u) +
				(a[i1]![k0]![j]! * (1 - w) + a[i1]![k1]![j]! * w) * u;
			const c1 =
				(b[i0]![k0]![j]! * (1 - w) + b[i0]![k1]![j]! * w) * (1 - u) +
				(b[i1]![k0]![j]! * (1 - w) + b[i1]![k1]![j]! * w) * u;
			ROW[j] = c0 * (1 - v) + c1 * v;
		}
	}
	return ROW;
};

// Where among NBA men a defender waits on his man up the floor (see
// transitionAim), `since` seconds after the ball changed hands: at his own
// draw `q` - or, if he is back further than that already (`me`, where he
// is), where he is among them. Back, a defender
// gives ground as the play comes at him, keeping his place among them: he
// does not run back out up the floor to where his draw would have had him
// meet it. (NBA men a long way up the floor when the ball changes hands all
// but never go further out before coming back: the spread at a given man
// and ball is where each of them happened to be, not where each went to
// meet it.)
export const transitionQ = (
	man: { x: number; y: number },
	ball: { x: number; y: number },
	rim: { x: number; y: number },
	onBall: boolean,
	q: number,
	since: number,
	me?: { x: number; y: number },
): number => {
	const own = Math.max(q, QS[0]!);
	if (!me) {
		return own;
	}
	const row = rowAt(
		Math.hypot(man.x - rim.x, man.y - rim.y),
		Math.hypot(ball.x - rim.x, ball.y - rim.y),
		onBall,
		since,
	);
	return Math.min(own, qAt(row, Math.hypot(me.x - rim.x, me.y - rim.y)));
};

// Where a defender waits on his man `man` up the floor, the ball at `ball`,
// attacking the rim at `rim`, `since` seconds after the ball changed hands:
// `q` his place among NBA men (see transitionQ).
export const transitionAim = (
	man: { x: number; y: number },
	ball: { x: number; y: number },
	rim: { x: number; y: number },
	onBall: boolean,
	q: number,
	since: number,
): { x: number; y: number } => {
	// (Out from the rim toward the floor is +x here.)
	const sx = rim.x < 47 ? 1 : -1;
	const mx = (man.x - rim.x) * sx;
	const my = man.y - rim.y;
	const dm = Math.hypot(mx, my);
	const bx = (ball.x - rim.x) * sx;
	const by = ball.y - rim.y;
	const db = Math.hypot(bx, by);
	at(TRANS_D_MAN, dm);
	const i0 = atI0;
	const i1 = atI1;
	const u = atU;
	let r = atQLow(rowAt(dm, db, onBall, since), q);
	// (Never out past his man.)
	r = Math.min(r, dm - 1.5);
	const a0 = TRANS_D_ANGLE[i0]!;
	const a1 = TRANS_D_ANGLE[i1]!;
	const am = Math.atan2(my, Math.max(mx, 0.01));
	const ab = Math.atan2(by, Math.max(bx, 0.01));
	const a = onBall
		? (a0[2]! * (1 - u) + a1[2]! * u) * am
		: (a0[0]! * (1 - u) + a1[0]! * u) * am +
			(a0[1]! * (1 - u) + a1[1]! * u) * (ab - am);
	return { x: rim.x + sx * r * Math.cos(a), y: rim.y + r * Math.sin(a) };
};

// HOW HARD HE GETS BACK: each defender 50 ft or more from the rim he now
// defends as the ball changes hands, his quickest second running back to
// it in the five after - by how far he has to go and how far ahead of all
// of theirs he already is. (15 SportVU games of 2015-16, the 6 the 3D game
// is measured against held out: 7,600 runs back. The median, at 60 ft out
// with none of theirs behind him, 13.5 ft/s on a push - the ball over half
// court within 4 s - and 11.1 not; 0.14 ft/s more a foot further out he
// is, from 50 ft to 95, and 0.10 less a foot nearer the rim he is than the
// nearest of theirs, to 25 ft: the man already back with nobody ahead of
// him eases back, the man the length of the floor away runs - within two
// tenths of the median in every band. A man's own draw about it the 10th,
// 25th, 50th, 75th, 90th percentiles of what is left. None quicker than 19
// ft/s at the 90th - nobody runs back flat out the way he would after a
// loose ball. Off a missed free throw the men up top, 52 ft out and 14
// ahead, got back at 6.1 ft/s, the men off the lane at 13.4, the shooter
// 11.6; ours, on one draw for every man wherever he was, at 11.0, 16.7 and
// 15.6.)
const RUN_BACK_AT = { push: 13.5, not: 11.1 };
const RUN_BACK_OUT: [number, number] = [50, 95];
const RUN_BACK_FAR = 0.14;
const RUN_BACK_AHEAD = 25;
const RUN_BACK_EASE = 0.1;
// prettier-ignore
const RUN_BACK_PUSH = [-3.0, -1.5, 0, 1.7, 3.4];
// prettier-ignore
const RUN_BACK = [-3.4, -1.7, 0, 1.5, 2.8];

// How fast (ft/s) a defender gets back, at `q` (0-1) among NBA men -
// harder on a push: `out` feet from the rim he gets back to, `ahead` feet
// nearer it than the nearest of theirs (behind one of them: less than 0).
export const runBackPace = (
	q: number,
	push: boolean,
	out: number,
	ahead: number,
): number =>
	(push ? RUN_BACK_AT.push : RUN_BACK_AT.not) +
	RUN_BACK_FAR *
		(Math.min(RUN_BACK_OUT[1], Math.max(RUN_BACK_OUT[0], out)) - 60) -
	RUN_BACK_EASE * Math.min(RUN_BACK_AHEAD, Math.max(0, ahead)) +
	atQ(push ? RUN_BACK_PUSH : RUN_BACK, q);
