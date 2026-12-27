CREATE TABLE workspace_membership (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  workspace_id uuid NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
  user_id uuid NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
  status text NOT NULL CHECK (status IN ('pending','accepted','closed')),
  sent_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (workspace_id, user_id)
);
CREATE INDEX workspace_membership_inbox ON workspace_membership(user_id,status);
CREATE TABLE workspace_invite_limits (
  owner_id uuid PRIMARY KEY REFERENCES users(user_id) ON DELETE CASCADE,
  started_at timestamptz NOT NULL,
  attempts integer NOT NULL
);
