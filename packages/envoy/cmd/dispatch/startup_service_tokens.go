package main

func (state *startupState) startServiceTokens() {
	serviceTokens := serviceTokenVerifier(state.boot)
	if serviceTokens != nil {
		logServiceTokens(state.boot)
		go serviceTokens.Run(state.ctx)
	}
	state.serviceTokens = serviceTokens
}
