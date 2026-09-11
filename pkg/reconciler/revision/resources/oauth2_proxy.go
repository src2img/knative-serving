/*
Copyright 2026 IBM Corp.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
*/

package resources

import (
	"errors"
	"fmt"
	"os"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/intstr"
	"knative.dev/pkg/ptr"
	v1 "knative.dev/serving/pkg/apis/serving/v1"
)

const (
	// OIDCAuthenticationEnvVar is the environment variable, set on the controller and webhook, that enables the OIDC authentication feature when it has a true value.
	OIDCAuthenticationEnvVar = "CE_OIDC_AUTHENTICATION"

	// Oauth2ProxyImageEnvVar is the environment variable, set on the controller, that holds the oauth2-proxy sidecar image.
	Oauth2ProxyImageEnvVar = "OAUTH2_PROXY_IMAGE"

	// Oauth2ProxyConfigSecretAnnotation is the Code Engine per-ksvc annotation that names
	// the Kubernetes Secret holding the oauth2-proxy configuration.
	// When present, the revision reconciler injects the ce-oauth2-proxy sidecar.
	Oauth2ProxyConfigSecretAnnotation = "codeengine.cloud.ibm.com/oauth2-proxy-config-secret"

	// Oauth2ProxyConfigConfigMapAnnotation is the annotation that holds the name of Kubernetes Configmap holding the oauth2-proxy additional/optional configuration
	Oauth2ProxyConfigConfigMapAnnotation = "codeengine.cloud.ibm.com/oauth2-proxy-config-configmap"

	// Oauth2ProxyConfigSecretType is the Kubernetes Secret type that the secret referenced by Oauth2ProxyConfigSecretAnnotation must have.
	Oauth2ProxyConfigSecretType corev1.SecretType = "codeengine.cloud.ibm.com/oauth2"

	// Oauth2ProxyCPUAnnotation is the annotation that holds the CPU quantity (used for both request and limit) of the oauth2-proxy sidecar.
	Oauth2ProxyCPUAnnotation = "codeengine.cloud.ibm.com/oauth2-proxy-cpu"

	// Oauth2ProxyMemoryAnnotation is the annotation that holds the memory quantity (used for both request and limit) of the oauth2-proxy sidecar.
	Oauth2ProxyMemoryAnnotation = "codeengine.cloud.ibm.com/oauth2-proxy-memory"

	Oauth2ProxyContainerName = "ce-oauth2-proxy"
)

var (
	// defaultOauth2ProxyCPU is the CPU applied to the oauth2-proxy sidecar when the annotation is missing or invalid.
	defaultOauth2ProxyCPU = resource.MustParse("125m")

	// defaultOauth2ProxyMemory is the memory applied to the oauth2-proxy sidecar when the annotation is missing or invalid.
	defaultOauth2ProxyMemory = resource.MustParse("250M")

	// oauth2ProxyEphemeralStorageRequest is the ephemeral-storage request of the oauth2-proxy sidecar.
	oauth2ProxyEphemeralStorageRequest = resource.MustParse("400M")

	// oauth2ProxyEphemeralStorageLimit is the ephemeral-storage limit of the oauth2-proxy sidecar.
	oauth2ProxyEphemeralStorageLimit = resource.MustParse("400M")

	// oauth2ProxySecurityContext is the hardened security context of the oauth2-proxy sidecar.
	oauth2ProxySecurityContext = &corev1.SecurityContext{
		Privileged:               ptr.Bool(false),
		AllowPrivilegeEscalation: ptr.Bool(false),
		ReadOnlyRootFilesystem:   ptr.Bool(true),
		RunAsNonRoot:             ptr.Bool(true),
		RunAsUser:                ptr.Int64(1000),
		RunAsGroup:               ptr.Int64(1000),
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}
)

const (
	oauth2ProxyContainerPortName = "ce-oauth2-port"

	oauth2ProxyHTTPAddressEnv = "OAUTH2_PROXY_HTTP_ADDRESS"
	oauth2ProxyUpstreamsEnv   = "OAUTH2_PROXY_UPSTREAMS"
)

type oauth2ProxyRevisionConfig struct {
	ConfigSecretName    string
	ConfigConfigMapName string
}

// IsOIDCAuthenticationEnabled reports whether the oauth2-proxy sidecar should be injected
// for this revision. It checks 2 conditions:
//  1. codeengine-level feature is enabled via the CE_OIDC_AUTHENTICATION environment variable.
//  2. Oauth2ProxyConfigSecretAnnotation that holds config secret name. (This is the per-revision).
func IsOIDCAuthenticationEnabled(rev *v1.Revision) bool {
	enabled, _ := strconv.ParseBool(os.Getenv(OIDCAuthenticationEnvVar))

	return enabled &&
		rev.Annotations[Oauth2ProxyConfigSecretAnnotation] != ""
}

func MakeOauth2ProxyContainer(rev *v1.Revision) (corev1.Container, error) {
	oauth2ProxyImage := os.Getenv(Oauth2ProxyImageEnvVar)
	if oauth2ProxyImage == "" {
		return corev1.Container{}, errors.New(Oauth2ProxyImageEnvVar + " environment variable cannot be empty or unset")
	}

	oauth2ProxyPort := getOauth2ProxyPort(rev)
	oauth2ProxyConfig := oauth2ProxyRevisionConfig{
		ConfigSecretName:    rev.Annotations[Oauth2ProxyConfigSecretAnnotation],
		ConfigConfigMapName: rev.Annotations[Oauth2ProxyConfigConfigMapAnnotation],
	}

	// getUserPort is a pure read of rev.Spec hence safe to call independently here.
	// userPort never changes after container construction, so this value is always correct.
	userPort := getUserPort(rev)

	oauth2ProxyContainer := corev1.Container{
		Name:  Oauth2ProxyContainerName,
		Image: oauth2ProxyImage,
		Ports: []corev1.ContainerPort{{
			Name:          oauth2ProxyContainerPortName,
			ContainerPort: oauth2ProxyPort,
		}},
		Env: buildOauth2ProxyEnv(oauth2ProxyPort, userPort),

		// The current append order causes the secret env have precendence over configmap.
		EnvFrom: append(
			buildOauth2ProxyEnvFromConfigMap(oauth2ProxyConfig.ConfigConfigMapName),
			buildOauth2ProxyEnvFromSecret(oauth2ProxyConfig.ConfigSecretName)...,
		),
		ReadinessProbe: buildOauth2ProxyReadinessProbe(oauth2ProxyPort),
		Resources:      buildOauth2ProxyResources(rev),

		Lifecycle:       userLifecycle,
		SecurityContext: oauth2ProxySecurityContext.DeepCopy(),
	}

	return oauth2ProxyContainer, nil
}

// buildOauth2ProxyResources builds the resource requirements of the oauth2-proxy sidecar. CPU and memory are read from the revision annotations, falling back to the defaults when either annotation is missing or invalid. CPU and memory Requests and Limits are always identical. Ephemeral storage is fixed, with a request of 50M and a limit of 200M.
func buildOauth2ProxyResources(rev *v1.Revision) corev1.ResourceRequirements {
	cpu, memory := parseOauth2ProxyResources(rev.Annotations)

	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:              cpu.DeepCopy(),
			corev1.ResourceMemory:           memory.DeepCopy(),
			corev1.ResourceEphemeralStorage: oauth2ProxyEphemeralStorageRequest.DeepCopy(),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:              cpu.DeepCopy(),
			corev1.ResourceMemory:           memory.DeepCopy(),
			corev1.ResourceEphemeralStorage: oauth2ProxyEphemeralStorageLimit.DeepCopy(),
		},
	}
}

// parseOauth2ProxyResources returns the CPU and memory of the oauth2-proxy sidecar. The annotation values are only used if both are set and valid; otherwise both defaults are returned.
func parseOauth2ProxyResources(annotations map[string]string) (cpu, memory resource.Quantity) {
	cpuValue, cpuOK := annotations[Oauth2ProxyCPUAnnotation]
	memoryValue, memoryOK := annotations[Oauth2ProxyMemoryAnnotation]
	if !cpuOK || !memoryOK {
		return defaultOauth2ProxyCPU, defaultOauth2ProxyMemory
	}

	cpu, err := resource.ParseQuantity(cpuValue)
	if err != nil {
		return defaultOauth2ProxyCPU, defaultOauth2ProxyMemory
	}
	memory, err = resource.ParseQuantity(memoryValue)
	if err != nil {
		return defaultOauth2ProxyCPU, defaultOauth2ProxyMemory
	}
	return cpu, memory
}

func buildOauth2ProxyEnv(oauth2ProxyPort, userPort int32) []corev1.EnvVar {
	return []corev1.EnvVar{{
		Name: oauth2ProxyHTTPAddressEnv,
		// This has to be 0.0.0.0 to allow the kubernetes readiness probes to work
		Value: fmt.Sprintf("http://0.0.0.0:%d", oauth2ProxyPort),
	}, {
		Name:  oauth2ProxyUpstreamsEnv,
		Value: fmt.Sprintf("http://127.0.0.1:%d", userPort),
	}}
}

func buildOauth2ProxyEnvFromSecret(name string) []corev1.EnvFromSource {
	if name == "" {
		return nil
	}
	return []corev1.EnvFromSource{{
		SecretRef: &corev1.SecretEnvSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: name},
		},
	}}
}

func buildOauth2ProxyEnvFromConfigMap(name string) []corev1.EnvFromSource {
	if name == "" {
		return nil
	}
	return []corev1.EnvFromSource{{
		ConfigMapRef: &corev1.ConfigMapEnvSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: name},
		},
	}}
}

func buildOauth2ProxyReadinessProbe(port int32) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
			Path:   "/ready",
			Port:   intstr.FromInt32(port),
			Scheme: corev1.URISchemeHTTP,
		}},
		PeriodSeconds:    1,
		TimeoutSeconds:   1,
		SuccessThreshold: 1,
		FailureThreshold: 3,
	}
}

func getOauth2ProxyPort(rev *v1.Revision) int32 {

	port := int32(4180)
	for {
		used := false
		for _, container := range append(rev.Spec.InitContainers, rev.Spec.Containers...) {
			for _, containerPort := range container.Ports {
				if containerPort.ContainerPort == port {
					used = true
					break
				}
			}
			if used {
				break
			}
		}
		if !used {
			return port
		}
		port++
	}
}

// rewriteQueueProxyUserPort overwrites the USER_PORT env var on the queue-proxy container
// so that it points at newPort instead of the original user-container port. This is required when the oauth2-proxy sidecar is injected: the flow chain becomes queue-proxy → oauth2-proxy → user container, so queue-proxy must forward to oauth2-proxy.
// Note: the queue-proxy still probes the user-container.
func rewriteQueueProxyUserPort(queueContainer *corev1.Container, newPort int32) {
	for i := range queueContainer.Env {
		if queueContainer.Env[i].Name == "USER_PORT" {
			queueContainer.Env[i].Value = strconv.Itoa(int(newPort))
			return
		}
	}
}
