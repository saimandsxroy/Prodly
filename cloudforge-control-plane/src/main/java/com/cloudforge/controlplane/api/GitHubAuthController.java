package com.cloudforge.controlplane.api;

import com.cloudforge.controlplane.auth.GitHubOAuthService;
import com.cloudforge.controlplane.domain.UnauthorizedException;
import com.cloudforge.controlplane.security.JwtSessionService;
import com.cloudforge.controlplane.security.OAuthSessionFilter;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseCookie;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.time.Duration;

@RestController
@RequestMapping("/api/v1/auth")
public class GitHubAuthController {

    private final GitHubOAuthService gitHubOAuthService;

    public GitHubAuthController(GitHubOAuthService gitHubOAuthService) {
        this.gitHubOAuthService = gitHubOAuthService;
    }

    @GetMapping("/github/login")
    public ResponseEntity<?> initiateGitHubLogin(
            @RequestParam(name = "redirect", defaultValue = "false") boolean redirect,
            @RequestParam(name = "redirect_uri", required = false) String redirectUri) {
        GitHubOAuthService.AuthorizationRequest authReq = gitHubOAuthService.initiateLogin(redirectUri);
        if (redirect) {
            return ResponseEntity.status(HttpStatus.FOUND)
                    .location(URI.create(authReq.authorizeUrl()))
                    .build();
        }
        return ResponseEntity.ok(authReq);
    }

    @GetMapping("/github/callback")
    public ResponseEntity<GitHubOAuthService.OAuthLoginResult> handleGitHubCallback(
            @RequestParam("code") String code,
            @RequestParam("state") String state) {
        GitHubOAuthService.OAuthLoginResult result = gitHubOAuthService.exchangeCodeAndLogin(code, state);

        ResponseCookie cookie = ResponseCookie.from(OAuthSessionFilter.SESSION_COOKIE_NAME, result.token())
                .httpOnly(true)
                .path("/")
                .sameSite("Lax")
                .maxAge(Duration.ofDays(1))
                .build();

        return ResponseEntity.ok()
                .header(HttpHeaders.SET_COOKIE, cookie.toString())
                .body(result);
    }

    @GetMapping("/me")
    public GitHubOAuthService.UserProfileView currentUser(HttpServletRequest request) {
        Object attr = request.getAttribute(OAuthSessionFilter.ATTR_AUTHENTICATED_USER);
        if (!(attr instanceof JwtSessionService.AuthenticatedUser authUser)) {
            throw new UnauthorizedException("Not authenticated");
        }
        return gitHubOAuthService.getCurrentUserProfile(authUser.userId());
    }

    @PostMapping("/logout")
    public ResponseEntity<Void> logout() {
        ResponseCookie cleared = ResponseCookie.from(OAuthSessionFilter.SESSION_COOKIE_NAME, "")
                .httpOnly(true)
                .path("/")
                .sameSite("Lax")
                .maxAge(Duration.ZERO)
                .build();
        return ResponseEntity.noContent()
                .header(HttpHeaders.SET_COOKIE, cleared.toString())
                .build();
    }
}
