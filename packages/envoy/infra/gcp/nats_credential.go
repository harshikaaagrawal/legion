package gcp

// The NATS credential an Envoy container connects with, the same for gcp:ClusteredNatsHub's
// session listener and gcp:Dispatch's app and listener: one file in one volume of its pod, mounted
// read-only at natsCredentialDir (natsCredentialMount), the seed's in the seeded mode, which
// natsSeedEnv names, and, with natsAudience, a projected token of the pod's own ServiceAccount
// (natsTokenCredential); seed-stat, the init container that shows a seeded reader's seed file's
// attributes without reading it (seedStatContainer); and the one check of the characters of a
// natsAudience (checkNatsAudience).

import (
	corev1 "github.com/pulumi/pulumi-kubernetes/sdk/v4/go/kubernetes/core/v1"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"

	"github.com/sjawhar/envoy/infra/core"
	"github.com/sjawhar/envoy/internal/bus"
)

// Where an Envoy container mounts its pod's NATS credential, read-only, its volume named for the
// one file it holds: the seed, which NATS_NKEY_SEED_FILE names, the one file of the hub listener's
// operator Secret or of Dispatch's SecretProviderClass <hostname>-nats-seed, or, with
// natsAudience, the projected token of the pod's own ServiceAccount, which NATS_SERVICE_TOKEN_FILE
// (bus.ServiceTokenFileEnvVar) names. natsTokenSeconds is that token's expirationSeconds: the
// kubelet rewrites the file at 80% of that life, 48 minutes, ahead of the 50 minutes at which the
// bus moves to a later token (natscred.ServiceRenewBefore, ten minutes before the token it
// connected with lapses), and the auth service admits a platform token that lives at most an hour
// and its clock skew past its issue (natscallout's longestServiceToken).
const (
	natsCredentialDir = "/var/run/secrets/envoy"
	natsSeedFile      = "nats-seed"
	natsTokenFile     = "nats-token"
	natsTokenSeconds  = 3600
)

// natsTokenCredential is the token mode's NATS credential for audience: the one variable naming
// its file, NATS_SERVICE_TOKEN_FILE, whose token the container presents to the NATS auth service
// as user "service" (internal/bus, credential), and the pod's volume holding it, the projected
// token of the pod's own ServiceAccount for audience, which the kubelet mints into the pod and
// rewrites in place before it lapses.
func natsTokenCredential(audience string) (corev1.EnvVarArgs, corev1.VolumeArgs) {
	return valueEnv(bus.ServiceTokenFileEnvVar, natsCredentialDir+"/"+natsTokenFile),
		corev1.VolumeArgs{Name: pulumi.String(natsTokenFile), Projected: &corev1.ProjectedVolumeSourceArgs{Sources: corev1.VolumeProjectionArray{
			corev1.VolumeProjectionArgs{ServiceAccountToken: &corev1.ServiceAccountTokenProjectionArgs{
				Audience: pulumi.String(audience), ExpirationSeconds: pulumi.Int(natsTokenSeconds), Path: pulumi.String(natsTokenFile),
			}},
		}}}
}

// natsSeedEnv is the seeded mode's one variable naming its NATS credential's file,
// NATS_NKEY_SEED_FILE, the seed at natsCredentialDir, whichever volume of the pod holds it.
func natsSeedEnv() corev1.EnvVarArgs {
	return valueEnv("NATS_NKEY_SEED_FILE", natsSeedPath)
}

// natsSeedPath is the seed file's path, which NATS_NKEY_SEED_FILE names and seed-stat examines.
const natsSeedPath = natsCredentialDir + "/" + natsSeedFile

// seedStatScript is seed-stat's one shell line, which /bin/sh -c runs with seed-stat as its $0 and
// the seed paths as its positional arguments. It prints the uid and every group it runs as, then
// for each path the type, numeric uid and gid and octal mode of the file the path names, through
// the Secret volume's symlink to its target (stat -L): one line each,
//
//	seed-stat reader uid=<uid> groups=<gid> <gid>…
//	seed-stat path=<path> type=<GNU stat %F> uid=<uid> gid=<gid> mode=<GNU stat %a>
//
// or, for a path it cannot stat, seed-stat path=<path> stat=failed. %F can hold spaces ("regular
// file") and %a is the octal mode with no leading zero. It reads no file's content, sets no shell
// option, and ends in exit 0 whatever stat answered, so the container always succeeds and never
// holds its pod: it reports, and the reader's own check of the file decides. The envoy image's
// last stage, debian:bookworm-slim, holds sh (dash), stat and id (packages/envoy/docker/Dockerfile).
const seedStatScript = `printf 'seed-stat reader uid=%s groups=%s\n' "$(id -u)" "$(id -G)"; ` +
	`for path do stat -L -c 'seed-stat path=%n type=%F uid=%u gid=%g mode=%a' "$path" 2>/dev/null || printf 'seed-stat path=%s stat=failed\n' "$path"; done; exit 0`

// seedStatContainer is seed-stat, the init container that runs before reader, a container that
// reads the NATS seed at natsSeedPath, in its pod: reader's own image, at the digest the component
// already deploys, with reader's resources and security context, so the uid and groups it prints
// are the reader's and it adds no image input; seed, reader's own read-only mount of the seed
// volume, as its only mount; and the command /bin/sh -c seedStatScript seed-stat natsSeedPath,
// which replaces the image's entrypoint. It sets nothing else: no environment, no probe, and no
// restartPolicy, so it runs once, to its end, before the pod's other containers start.
func seedStatContainer(reader corev1.ContainerArgs, seed corev1.VolumeMountArgs) corev1.ContainerArgs {
	return corev1.ContainerArgs{
		Name:            pulumi.String("seed-stat"),
		Image:           reader.Image,
		Command:         pulumi.ToStringArray([]string{"/bin/sh", "-c", seedStatScript, "seed-stat", natsSeedPath}),
		Resources:       reader.Resources,
		SecurityContext: reader.SecurityContext,
		VolumeMounts:    corev1.VolumeMountArray{seed},
	}
}

// natsCredentialMount is a container's read-only mount of volume, its pod's NATS credential, at
// natsCredentialDir.
func natsCredentialMount(volume corev1.VolumeArgs) corev1.VolumeMountArgs {
	return corev1.VolumeMountArgs{Name: volume.Name, MountPath: pulumi.String(natsCredentialDir), ReadOnly: pulumi.Bool(true)}
}

// checkNatsAudience refuses audience, the natsAudience that input names, holding whitespace or a
// control character anywhere (holdsSpaceOrControl), as a clustered hub listener's oidcAudience is
// refused: the broker trims its own audience, BROKER_NATS_K8S_AUDIENCE, so a token minted for an
// audience with leading or trailing whitespace would never verify, and the rule is held to the
// whole audience rather than its ends. The refusal is a core.InputError naming input:
// <path>.natsAudience on the hub's listener, natsAudience on gcp:Dispatch.
func checkNatsAudience(input, audience string) error {
	if holdsSpaceOrControl(audience) {
		return core.InputErrorf(input, "%s %q holds whitespace or a control character, which natsAudience may hold nowhere, as a clustered hub listener's oidcAudience may not; "+
			"the broker trims its own audience, BROKER_NATS_K8S_AUDIENCE, so a token minted for one with leading or trailing whitespace would never verify", input, audience)
	}
	return nil
}
