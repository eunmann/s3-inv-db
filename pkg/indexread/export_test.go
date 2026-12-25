package indexread

// Work is the prefixes a split's search opened, and the rows and block
// bounds it read.
type Work struct{ Opened, Rows, Bounds int }

func (s *Space) Work() Work { return Work{s.work.opened, s.work.rows, s.work.bounds} }

func (c *Changes) Work() Work { return Work{c.work.opened, c.work.rows, c.work.bounds} }
