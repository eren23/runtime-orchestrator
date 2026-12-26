package program

// AssignIdentities binds proposals to the server's decision and ordered action
// position. It never edits an existing journal or the caller's proposal.
func AssignIdentities(decision string, out Output) Output {
	if out.Actions != nil {
		actions := make([]Action, len(out.Actions))
		copy(actions, out.Actions)
		out.Actions = actions
	}
	for i := range out.Actions {
		a := &out.Actions[i]
		a.ID = ActionID(decision, i)
		if a.Artifact != nil {
			artifact := *a.Artifact
			artifact.ID = a.ID
			a.Artifact = &artifact
		}
	}
	return out
}
