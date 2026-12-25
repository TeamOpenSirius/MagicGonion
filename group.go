package magicgonion

import (
	"slices"
	"sync"
)

// Group mirrors Cysharp MagicOnion's IGroup, providing concurrency-safe room membership
// and zero-reencode broadcast fan-out to connected StreamingHub clients.
type Group struct {
	name    string
	repo    *GroupRepository
	mu      sync.RWMutex
	members map[string]*Connection
}

// Name returns the group's name.
func (g *Group) Name() string { return g.name }

// Count returns the current number of connections in the group.
func (g *Group) Count() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.members)
}

// MemberIDs returns a snapshot of all connection ContextIDs currently in the group.
func (g *Group) MemberIDs() []string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	ids := make([]string, 0, len(g.members))
	for id := range g.members {
		ids = append(ids, id)
	}
	return ids
}

// Add registers conn in this group and records the membership on conn for automatic
// cleanup when conn disconnects.
func (g *Group) Add(conn *Connection) {
	g.mu.Lock()
	g.members[conn.ContextID()] = conn
	g.mu.Unlock()
	conn.trackGroup(g)
}

// Remove removes conn from this group and prunes the group from its repository if empty.
func (g *Group) Remove(conn *Connection) {
	g.removeByID(conn.ContextID())
	conn.untrackGroup(g)
}

func (g *Group) removeByID(contextID string) {
	g.mu.Lock()
	delete(g.members, contextID)
	empty := len(g.members) == 0
	g.mu.Unlock()

	if empty && g.repo != nil {
		g.repo.pruneIfEmpty(g.name, g)
	}
}

// Broadcast encodes [FNV1A32(methodName), encodedArgs] once and sends it to all members.
func (g *Group) Broadcast(methodName string, args ...any) error {
	return g.BroadcastByID(FNV1A32(methodName), args...)
}

// BroadcastByID encodes [methodID, encodedArgs] once and sends it to all members.
func (g *Group) BroadcastByID(methodID int32, args ...any) error {
	frame, err := EncodeBroadcastArgs(methodID, args...)
	if err != nil {
		return err
	}
	g.fanout(frame, nil, nil)
	return nil
}

// BroadcastExcept sends a server-push event to all members except those in excludeIDs.
func (g *Group) BroadcastExcept(excludeIDs []string, methodName string, args ...any) error {
	frame, err := EncodeBroadcastArgs(FNV1A32(methodName), args...)
	if err != nil {
		return err
	}
	g.fanout(frame, excludeIDs, nil)
	return nil
}

// BroadcastExceptSelf sends a server-push event to all members except conn.
func (g *Group) BroadcastExceptSelf(conn *Connection, methodName string, args ...any) error {
	return g.BroadcastExcept([]string{conn.ContextID()}, methodName, args...)
}

// BroadcastToSelf sends a server-push event only to conn.
func (g *Group) BroadcastToSelf(conn *Connection, methodName string, args ...any) error {
	frame, err := EncodeBroadcastArgs(FNV1A32(methodName), args...)
	if err != nil {
		return err
	}
	return conn.EnqueueRaw(frame)
}

// BroadcastTo sends a server-push event only to members matching targetIDs
// (equivalent to MagicOnion's group.CreateBroadcasterTo(contextId)).
func (g *Group) BroadcastTo(targetIDs []string, methodName string, args ...any) error {
	frame, err := EncodeBroadcastArgs(FNV1A32(methodName), args...)
	if err != nil {
		return err
	}
	g.fanout(frame, nil, targetIDs)
	return nil
}

func (g *Group) fanout(frame []byte, excludeIDs, includeIDs []string) {
	g.mu.RLock()
	targets := make([]*Connection, 0, len(g.members))
	if includeIDs != nil {
		for _, id := range includeIDs {
			if c, ok := g.members[id]; ok {
				targets = append(targets, c)
			}
		}
	} else {
		for id, c := range g.members {
			if len(excludeIDs) > 0 && slices.Contains(excludeIDs, id) {
				continue
			}
			targets = append(targets, c)
		}
	}
	g.mu.RUnlock()

	for _, c := range targets {
		_ = c.EnqueueRaw(frame)
	}
}

// GroupRepository manages named Groups for a StreamingHub (equivalent to IGroupRepository).
type GroupRepository struct {
	mu     sync.RWMutex
	groups map[string]*Group
}

// NewGroupRepository creates an empty GroupRepository.
func NewGroupRepository() *GroupRepository {
	return &GroupRepository{
		groups: make(map[string]*Group),
	}
}

// Add adds conn to the named group, creating the group if it does not yet exist.
func (r *GroupRepository) Add(name string, conn *Connection) *Group {
	r.mu.Lock()
	g, ok := r.groups[name]
	if !ok {
		g = &Group{
			name:    name,
			repo:    r,
			members: make(map[string]*Connection),
		}
		r.groups[name] = g
	}
	r.mu.Unlock()

	g.Add(conn)
	return g
}

// Get returns an existing group by name, or nil if it does not exist.
func (r *GroupRepository) Get(name string) *Group {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.groups[name]
}

// Count returns the number of active non-empty groups.
func (r *GroupRepository) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.groups)
}

func (r *GroupRepository) pruneIfEmpty(name string, g *Group) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if cur, ok := r.groups[name]; ok && cur == g && g.Count() == 0 {
		delete(r.groups, name)
	}
}
