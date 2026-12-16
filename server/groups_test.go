// Mochi server: the cycle check that guards nested group membership.
//
// Copyright © 2026 Mochisoft OU
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	goroutines "runtime/debug"
	"slices"
	"testing"
)

// group_graph returns a user database holding the given parent -> member
// edges between groups.
func group_graph(t *testing.T, edges [][2]string) *DB {
	t.Helper()
	test_data_directory(t)
	db := db_user(&User{UID: "u-groups"}, "user")
	for _, edge := range edges {
		db.row_write(reg_members, map[string]any{"parent": edge[0], "member": edge[1], "type": "group", "created": now()})
	}
	return db
}

// group_chain returns edges nesting n groups, g2 holding g1, g3 holding g2,
// and so on up to gn.
func group_chain(n int) [][2]string {
	var edges [][2]string
	for i := 1; i < n; i++ {
		edges = append(edges, [2]string{fmt.Sprintf("g%d", i+1), fmt.Sprintf("g%d", i)})
	}
	return edges
}

// The check answers whether making member a member of group would let a group
// contain itself. Only an edge that closes a loop is refused: a container may
// reach a group both directly and through a subgroup.
func TestGroupWouldCycle(t *testing.T) {
	cases := []struct {
		name   string
		edges  [][2]string
		group  string
		member string
		want   bool
	}{
		{"closing a three-group ring", [][2]string{{"a", "b"}, {"b", "c"}}, "c", "a", true},
		{"reversing a direct edge", [][2]string{{"a", "b"}}, "b", "a", true},
		{"a group inside itself", nil, "a", "a", true},
		{"a shortcut into an existing chain", [][2]string{{"x", "y"}, {"y", "z"}}, "x", "z", false},
		{"a group nowhere near the chain", [][2]string{{"a", "b"}, {"b", "c"}}, "d", "a", false},
		{"closing a ring of fifteen groups", group_chain(15), "g1", "g15", true},
		{"a shortcut down a chain of fifteen groups", group_chain(15), "g15", "g1", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			db := group_graph(t, c.edges)
			if got := db.group_would_cycle(c.group, c.member); got != c.want {
				t.Errorf("group_would_cycle(%q, %q) = %v with edges %v, want %v", c.group, c.member, got, c.edges, c.want)
			}
		})
	}
}

// The walks of the nesting go to its top, however deep, and end on a loop left
// in the data: a "No access" veto holds at any depth (access_vetoed), and a
// group's members are every user beneath it.
func TestGroupWalksReachTheTopOfTheNesting(t *testing.T) {
	db := group_graph(t, group_chain(15))
	db.row_write(reg_members, map[string]any{"parent": "g1", "member": "u1", "type": "user", "created": now()})

	levels, err := db.group_levels("u1")
	if err != nil {
		t.Fatal(err)
	}
	if len(levels) != 15 || len(levels[14]) != 1 || levels[14][0] != "g15" {
		t.Errorf("THE POINT: group_levels(u1) = %v, want 15 levels, the last [g15]", levels)
	}
	members := db.group_members("g15", true)
	if len(members) != 1 || members[0]["member"] != "u1" {
		t.Errorf("THE POINT: group_members(g15, recursive) = %v, want u1, fourteen groups down", members)
	}

	// A loop left in the data, from before the cycle check saw every length.
	db.row_write(reg_members, map[string]any{"parent": "g1", "member": "g15", "type": "group", "created": now()})
	levels, err = db.group_levels("u1")
	if err != nil {
		t.Fatal(err)
	}
	if len(levels) != 15 {
		t.Errorf("group_levels(u1) through a loop = %d levels, want each of the 15 groups once", len(levels))
	}
	if members := db.group_members("g15", true); len(members) != 1 {
		t.Errorf("group_members(g15, recursive) through a loop = %v, want u1 once", members)
	}
}

// A group's members, nested at any depth, are listed without the walk growing
// the goroutine's stack with the depth: a stack past its limit ends the
// process, which no recover sees. Here the limit is 4 MiB and the chain a
// hundred thousand groups deep, which a walk calling itself per level runs
// past.
func TestGroupMembersWalkKeepsItsOwnStack(t *testing.T) {
	db := group_graph(t, nil)
	db.exec("with recursive n(i) as (select 1 union all select i+1 from n where i<100000) insert into group_members (parent, member, type, created) select 'g'||(i+1), 'g'||i, 'group', 0 from n")
	db.row_write(reg_members, map[string]any{"parent": "g1", "member": "u1", "type": "user", "created": now()})
	limit := goroutines.SetMaxStack(4 << 20)
	defer goroutines.SetMaxStack(limit)
	members := db.group_members("g100001", true)
	if len(members) != 1 || members[0]["member"] != "u1" {
		t.Errorf("THE POINT: group_members(g100001, recursive) = %v, want u1, a hundred thousand groups down", members)
	}
}

// The members are listed depth first, each group's in the order the table
// gives them, every user once: a member group's users where it stands among
// its container's members, as the walk that called itself per group listed
// them.
func TestGroupMembersKeepTheirOrder(t *testing.T) {
	db := group_graph(t, nil)
	for _, edge := range [][3]string{
		{"top", "u1", "user"}, {"top", "a", "group"}, {"top", "u2", "user"}, {"top", "b", "group"}, {"top", "u5", "user"},
		{"a", "u3", "user"}, {"a", "b", "group"},
		{"b", "u4", "user"}, {"b", "u1", "user"}, {"b", "a", "group"},
	} {
		db.row_write(reg_members, map[string]any{"parent": edge[0], "member": edge[1], "type": edge[2], "created": now()})
	}
	var got []string
	for _, member := range db.group_members("top", true) {
		got = append(got, member["member"].(string))
	}
	// The walk as it was, calling itself per group.
	var want []string
	expanded := map[string]bool{}
	var expand func(group string)
	expand = func(group string) {
		if expanded[group] {
			return
		}
		expanded[group] = true
		var members []GroupMember
		if err := db.scans(&members, "select member, type from group_members where parent=?", group); err != nil {
			t.Fatal(err)
		}
		for _, member := range members {
			switch {
			case member.Type == "group":
				expand(member.Member)
			case !slices.Contains(want, member.Member):
				want = append(want, member.Member)
			}
		}
	}
	expand("top")
	if len(want) != 5 {
		t.Fatalf("CONTROL: the walk as it was listed %v, want five users", want)
	}
	if !slices.Equal(got, want) {
		t.Errorf("group_members(top, recursive) = %v, want %v", got, want)
	}
}
