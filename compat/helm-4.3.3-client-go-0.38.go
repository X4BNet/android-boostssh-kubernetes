// Copyright The Helm Authors.
// SPDX-License-Identifier: Apache-2.0
// Local compatibility addition for Helm 4.3.3 with client-go 0.38.
// Keep lazy initialization and delegate to the selected Kubernetes client.
package action

import (
	"context"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (s *secretClient) DeleteWithResult(ctx context.Context, name string, opts metav1.DeleteOptions) (metav1.APIResult, error) {
	if err := s.init(); err != nil {
		return nil, err
	}
	return s.client.CoreV1().Secrets(s.namespace).DeleteWithResult(ctx, name, opts)
}

func (c *configMapClient) DeleteWithResult(ctx context.Context, name string, opts metav1.DeleteOptions) (metav1.APIResult, error) {
	if err := c.init(); err != nil {
		return nil, err
	}
	return c.client.CoreV1().ConfigMaps(c.namespace).DeleteWithResult(ctx, name, opts)
}
