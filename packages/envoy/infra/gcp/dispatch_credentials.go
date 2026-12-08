package gcp

// The NATS credential the app's envoy-dispatch and the listener's envoy-listener connect with, one
// for both pods: the seed natsSeedSecret holds, or, with natsAudience, each pod's projected
// ServiceAccount token for that audience (newDispatchNATSCredential), and the refusals that hold
// the two inputs to exactly one of them (refuseDispatchNATSCredential).

import (
	corev1 "github.com/pulumi/pulumi-kubernetes/sdk/v4/go/kubernetes/core/v1"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"

	"github.com/sjawhar/envoy/infra/core"
)

// refuseDispatchNATSCredential holds natsSeedSecret and natsAudience, the two inputs that choose
// the pods' NATS credential, to exactly one of them before anything registers, each refusal a
// core.InputError: natsAudience beside natsSeedSecret is refused naming natsAudience, since each
// connection presents one credential and the bus refuses a token beside a seed when it starts;
// neither of them is refused naming natsSeedSecret, which is required unless natsAudience is set;
// and natsAudience holding whitespace or a control character anywhere is refused naming it
// (checkNatsAudience), since the broker trims its own audience, BROKER_NATS_K8S_AUDIENCE, so a
// token minted for one with leading or trailing whitespace would never verify. A seed in
// natsAudience is dispatchSeededInput's to refuse, before any of these, and natsAudience equal to
// another audience of the component, or to oidcIssuer, is refuseSharedAudiences'.
func refuseDispatchNATSCredential(args *DispatchArgs) error {
	if args.NatsAudience == "" {
		if args.NatsSeedSecret == nil {
			return core.InputErrorf("natsSeedSecret", "natsSeedSecret is required unless natsAudience is set")
		}
		return nil
	}
	if args.NatsSeedSecret != nil {
		return core.InputErrorf("natsAudience", "natsAudience is set beside natsSeedSecret: the app and the listener each connect to NATS as one identity, "+
			"the projected ServiceAccount token for natsAudience or the seed's user, and with natsAudience nothing of the seed is mounted or granted; unset natsSeedSecret, or natsAudience")
	}
	return checkNatsAudience("natsAudience", args.NatsAudience)
}

// dispatchNATSCredential is the NATS credential both Envoy containers connect with, prepared once
// (newDispatchNATSCredential) and taken whole by both pods: env is the one variable naming its
// file, which each container's environment holds in the place the seed's always held, and volume
// the pod's volume holding that file, which each container mounts read-only at natsCredentialDir
// (natsCredentialMount). seeded is whether that file is the seed, so that each pod runs seed-stat
// before its reader (seedStatContainer), and false with natsAudience. appGrants and listenerGrants
// are what the app's and the listener's Deployments each wait for before their pods can read the
// credential, nil where nothing is granted. listenerUID is the listener's account's uid where its
// pods mount the seed, and "" with natsAudience, where nothing reads it: the
// listenerServiceAccountUid output.
type dispatchNATSCredential struct {
	env                       corev1.EnvVarArgs
	volume                    corev1.VolumeArgs
	seeded                    bool
	appGrants, listenerGrants []pulumi.Resource
	listenerUID               pulumi.StringOutput
}

// newDispatchNATSCredential prepares the pods' NATS credential once both ServiceAccounts are
// registered: the app's, <hostname>, whose uid is appUID, and listenerAccount, <hostname>-listener.
// secrets is mountedSecrets' list, which holds natsSeedSecret exactly without natsAudience, and
// the credential is the seed exactly while it does.
//
// Without natsAudience it is the seed, as it always was: natsSeedSecret, which secrets lists
// first, so newDispatchKubernetes registers its SecretProviderClass <hostname>-nats-seed right
// after this, mounted through the CSI driver, in the volume built from its entry (csiVolume), as
// the file NATS_NKEY_SEED_FILE names (natsSeedEnv), which a pod reads only once its own account's
// principal holds roles/secretmanager.secretAccessor on the secret. Each of the two accounts holds
// it by name (newDispatchDatabase's two grants) and by uid (newDispatchSeedGrantByUID, registered
// here from each account's uid), and each Deployment waits for its own account's grants rather
// than racing IAM on the first deployment. Which of them the component registers is
// dispatchSettings' to decide: natsSeedGrantsByUid false leaves out the grants by uid, so each
// Deployment waits for its grant by name alone, and callerOwnsNetworkAdmissionAndSeedIam leaves out
// both kinds, the consumer's other program granting the seed, so no Deployment waits for a grant.
// The listener's uid is read here, where the seed is mounted, for its grant by uid and for the
// listenerServiceAccountUid output.
//
// With natsAudience it is each pod's projected token of its own ServiceAccount for that audience,
// the app's <hostname> and the listener's <hostname>-listener, which the kubelet mints into the pod
// and rewrites in place before it lapses, and which NATS_SERVICE_TOKEN_FILE names: each pod
// presents it to the NATS auth service as user "service" (internal/bus, credential), and both
// connect as Dispatch of machine id <hostname>, which the broker's BROKER_NATS_SERVICES admits by
// each account. Nothing of the seed is registered, no SecretProviderClass, since mountedSecrets
// lists no natsSeedSecret, and no grant by name or by uid, so neither account can read a seed and
// no Deployment waits on a grant; the listener's uid is not read at all.
func newDispatchNATSCredential(ctx *pulumi.Context, comp *Dispatch, name string, args *DispatchArgs, s dispatchSettings, secrets dispatchMountedSecrets, cloud *dispatchCluster, database *dispatchDatabase,
	appUID pulumi.StringOutput, listenerAccount *corev1.ServiceAccount,
) (dispatchNATSCredential, error) {
	var nats dispatchNATSCredential
	seed, seeded := secrets.byVolume(natsSeedFile)
	if !seeded {
		nats.env, nats.volume = natsTokenCredential(s.natsAudience)
		nats.listenerUID = pulumi.String("").ToStringOutput()
		return nats, nil
	}
	listenerName := s.hostname + "-listener"
	nats.env = natsSeedEnv()
	nats.volume = seed.csiVolume(s)
	nats.seeded = true
	nats.listenerUID = dispatchServiceAccountUID(ctx, dispatchType+" "+name, listenerName, listenerAccount)
	if s.natsSeedGrantsByName {
		nats.appGrants = append(nats.appGrants, database.seedAccessor)
		nats.listenerGrants = append(nats.listenerGrants, database.listenerSeedAccessor)
	}
	if s.natsSeedGrantsByUID {
		appGrantByUID, err := newDispatchSeedGrantByUID(ctx, comp, name, args, cloud, database, s.hostname, appUID)
		if err != nil {
			return dispatchNATSCredential{}, err
		}
		listenerGrantByUID, err := newDispatchSeedGrantByUID(ctx, comp, name, args, cloud, database, listenerName, nats.listenerUID)
		if err != nil {
			return dispatchNATSCredential{}, err
		}
		nats.appGrants = append(nats.appGrants, appGrantByUID)
		nats.listenerGrants = append(nats.listenerGrants, listenerGrantByUID)
	}
	return nats, nil
}
