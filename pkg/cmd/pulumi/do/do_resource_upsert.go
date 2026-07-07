// Copyright 2026, Pulumi Corporation.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package do

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/blang/semver"
	"github.com/gofrs/uuid"
	"github.com/spf13/cobra"

	"github.com/pulumi/pulumi/pkg/v3/backend"
	"github.com/pulumi/pulumi/pkg/v3/backend/display"
	backendSecrets "github.com/pulumi/pulumi/pkg/v3/backend/secrets"
	cmdBackend "github.com/pulumi/pulumi/pkg/v3/cmd/pulumi/backend"
	cmdConfig "github.com/pulumi/pulumi/pkg/v3/cmd/pulumi/config"
	cmdMetadata "github.com/pulumi/pulumi/pkg/v3/cmd/pulumi/metadata"
	cmdStack "github.com/pulumi/pulumi/pkg/v3/cmd/pulumi/stack"
	"github.com/pulumi/pulumi/pkg/v3/codegen/schema"
	"github.com/pulumi/pulumi/pkg/v3/engine"
	"github.com/pulumi/pulumi/pkg/v3/resource/deploy"
	"github.com/pulumi/pulumi/sdk/v3/go/common/diag"
	"github.com/pulumi/pulumi/sdk/v3/go/common/resource"
	"github.com/pulumi/pulumi/sdk/v3/go/common/tokens"
	"github.com/pulumi/pulumi/sdk/v3/go/common/util/cmdutil"
	pkgWorkspace "github.com/pulumi/pulumi/pkg/v3/workspace"
	"github.com/pulumi/pulumi/sdk/v3/go/common/workspace"
	codegenrpc "github.com/pulumi/pulumi/sdk/v3/proto/go/codegen"
)

// StatefulUpdateRequest describes a single-snippet stateful update. The `runStatefulUpdate` hook on
// packageCommand converts this into a backend.UpdateOperation targeting only the named snippet, so
// existing state in the stack is untouched.
//
// Proj / Root / Sink / ShowSecrets are carried here rather than pulled from ambient state so the
// hook stays a plain function — the production implementation captures ws / lm via closure at
// NewDoCmd time, and everything else per-invocation flows through this struct.
type StatefulUpdateRequest struct {
	Snippet     resource.Snippet
	TargetURN   resource.URN
	DryRun      bool
	ShowSecrets bool
	Proj        *workspace.Project
	Root        string
	Sink        diag.Sink
}

// StatefulUpdateResult carries whatever the caller wants to render after the update. For the first
// cut we only echo the snippet identity — the resource's post-update outputs will be plumbed
// through once we're reading them out of the returned snapshot.
type StatefulUpdateResult struct {
	SnippetUUID string
}

// RunStatefulUpdateFunc is the injection point for driving `backend.UpdateStack`. NewDoCmd assigns
// the default implementation (real backend + engine); tests substitute a capturing stub so the
// CLI-level construction of the snippet and target can be exercised without a live backend.
type RunStatefulUpdateFunc func(ctx context.Context, cmd *cobra.Command, req StatefulUpdateRequest) (*StatefulUpdateResult, error)

func (pc *packageCommand) newResourceUpsertCommand(res *schema.Resource) *cobra.Command {
	var inputFile string
	var yes bool
	cmd := &cobra.Command{
		Use:   "upsert <name>",
		Short: "Create a resource or fully replace an existing one",
		Long: "Create a resource or fully replace an existing one.\n\n" +
			"Adds a PCL snippet to the stack for the named resource and runs the deployment engine, " +
			"targeting only that snippet so no other resources are affected.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if pc.stateless {
				// Defensive: upsert isn't registered in stateless mode, but guard in case the tree
				// ever changes.
				return errors.New("`upsert` requires stateful mode (do not pass --stateless)")
			}
			if pc.runStatefulUpdate == nil {
				return errors.New("stateful `upsert` is not wired up in this build")
			}
			if err := pc.requireYesIfNonInteractive(yes); err != nil {
				return err
			}
			name := args[0]

			// --input-* flag composition into the snippet body isn't wired up yet (it needs a PCL
			// round-trip through the bound model). Fail loudly when they're set so users don't
			// silently lose values.
			if flags := collectInputFlags(cmd, "input", res.InputProperties); len(flags) > 0 {
				return errors.New("`upsert` does not yet support --input-* flags; use --input-file")
			}
			if inputFile == "" {
				return errors.New("--input-file is required")
			}

			ctx := cmd.Context()

			// Bind + type-check the PCL against the resource schema so we surface schema errors
			// here rather than deep inside the engine's snippet runner.
			if _, err := evaluateResourceFile(
				ctx, inputFile, "input", "pcl", res, pc.evalContext(),
				pc.converter, pc.loaderTarget, pc.packageDescriptor, nil,
			); err != nil {
				return fmt.Errorf("parse input file: %w", err)
			}

			// The snippet's Code is the raw file contents so user comments and formatting survive
			// the round trip. Composition with --input-* flags will re-emit from the bound model.
			code, err := os.ReadFile(inputFile)
			if err != nil {
				return fmt.Errorf("read input file: %w", err)
			}

			snippetUUID, err := uuid.NewV4()
			if err != nil {
				return fmt.Errorf("generate snippet uuid: %w", err)
			}
			snippet := resource.Snippet{
				UUID:       snippetUUID.String(),
				Name:       name,
				Type:       res.Token,
				Code:       string(code),
				Descriptor: packageDescriptorFromProto(pc.packageDescriptor),
			}

			// The snippet's resource URN uses the currently-selected project/stack; if we have no
			// project loaded we can't run a stateful update anyway (the backend needs a stack), so
			// fall back to the same "dev"/"default" placeholders resourceURN uses — the real
			// runStatefulUpdate implementation will error out before hitting the engine.
			ec := pc.evalContext()
			projName := tokens.PackageName(ec.ProjectName)
			stackName := tokens.QName(ec.Stack)
			if projName == "" {
				projName = "default"
			}
			if stackName == "" {
				stackName = "dev"
			}
			targetURN := resource.NewURN(stackName, projName, "", tokens.Type(res.Token), name)

			summary := fmt.Sprintf("This will upsert %s %q in stack %s/%s.\n", res.Token, name, projName, stackName)
			if err := pc.confirm(cmd, summary, "yes", yes); err != nil {
				return err
			}

			result, err := pc.runStatefulUpdate(ctx, cmd, StatefulUpdateRequest{
				Snippet:     snippet,
				TargetURN:   targetURN,
				DryRun:      pc.dryrun,
				ShowSecrets: pc.showSecrets,
				Proj:        pc.proj,
				Root:        pc.root,
				Sink:        pc.sink,
			})
			if err != nil {
				return err
			}
			if result != nil {
				fmt.Fprintf(cmd.OutOrStdout(), "upserted %s (snippet %s)\n", targetURN, result.SnippetUUID)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&inputFile, "input-file", "", "Path to a file containing resource inputs (PCL)")
	cmd.Flags().BoolVar(&yes, "yes", false,
		"Automatically approve and perform the operation without a confirmation prompt")
	addInputFlags(cmd, "input", res.InputProperties)
	return cmd
}

// DefaultRunStatefulUpdate returns the production implementation of the runStatefulUpdate hook. It
// opens the currently-selected stack via cmdStack.RequireStack, loads config + secrets, then calls
// backend.UpdateStack with a UpdateOperation whose engine options carry the snippet and target the
// snippet's URN.
//
// The returned closure captures ws / lm so callers don't have to plumb them through per
// invocation; per-command state (project, snippet, target) flows in via the request.
func DefaultRunStatefulUpdate(ws pkgWorkspace.Context, lm cmdBackend.LoginManager) RunStatefulUpdateFunc {
	return func(ctx context.Context, cmd *cobra.Command, req StatefulUpdateRequest) (*StatefulUpdateResult, error) {
		if req.Proj == nil {
			return nil, errors.New("`upsert` requires a Pulumi project (run inside a project directory)")
		}
		displayOpts := display.Options{Color: cmdutil.GetGlobalColorization()}
		s, err := cmdStack.RequireStack(
			ctx, req.Sink, ws, lm,
			"", /*stackName — use currently selected*/
			cmdStack.LoadOnly, displayOpts, "" /*configFile*/)
		if err != nil {
			return nil, fmt.Errorf("load stack: %w", err)
		}

		ssml := cmdStack.SecretsManagerLoader{FallbackToState: true}
		cfg, sm, err := cmdConfig.GetStackConfiguration(ctx, req.Sink, ssml, s, req.Proj, "")
		if err != nil {
			return nil, fmt.Errorf("get stack configuration: %w", err)
		}

		m, err := cmdMetadata.GetUpdateMetadata("pulumi do upsert", req.Root, "cli", "", false, cfg, cmd.Flags())
		if err != nil {
			return nil, fmt.Errorf("gather update metadata: %w", err)
		}

		snippetUUIDVal, err := uuid.FromString(req.Snippet.UUID)
		if err != nil {
			return nil, fmt.Errorf("snippet uuid: %w", err)
		}
		snippet := req.Snippet

		engineOpts := engine.UpdateOptions{
			Snippets:       map[uuid.UUID]*resource.Snippet{snippetUUIDVal: &snippet},
			TargetSnippets: []string{snippetUUIDVal.String()},
			Targets:        deploy.NewUrnTargets([]string{string(req.TargetURN)}),
			ShowSecrets:    req.ShowSecrets,
		}

		_, err = backend.UpdateStack(ctx, s, backend.UpdateOperation{
			Proj:               req.Proj,
			Root:               req.Root,
			M:                  m,
			Opts:               backend.UpdateOptions{Engine: engineOpts, Display: displayOpts},
			StackConfiguration: cfg,
			SecretsManager:     sm,
			SecretsProvider:    backendSecrets.DefaultProvider,
			Scopes:             backend.CancellationScopes,
		}, nil /* events */)
		if err != nil {
			return nil, err
		}
		return &StatefulUpdateResult{SnippetUUID: req.Snippet.UUID}, nil
	}
}

// packageDescriptorFromProto lifts the codegen-RPC schema request into the resource-layer
// PackageDescriptor stored in snippets. Snippets are serialized into state, so the descriptor must
// carry enough information for a later run to reload the same (possibly parameterized) package.
func packageDescriptorFromProto(req *codegenrpc.GetSchemaRequest) resource.PackageDescriptor {
	out := resource.PackageDescriptor{Name: req.Package}
	if req.Version != "" {
		if v, err := semver.ParseTolerant(req.Version); err == nil {
			out.Version = &v
		}
	}
	if req.Parameterization != nil {
		desc := &resource.ParameterizationDescriptor{
			Name:  req.Parameterization.Name,
			Value: req.Parameterization.Value,
		}
		if v, err := semver.ParseTolerant(req.Parameterization.Version); err == nil {
			desc.Version = v
		}
		out.Parameterization = desc
	}
	return out
}
