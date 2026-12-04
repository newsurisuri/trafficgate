/*
 * @(#)AdmissionSecretsTest.java
 *
 * SPDX-License-Identifier: BSD-3-Clause
 *
 * Copyright (c) 2026, ChangYeob Lee (surisuri)
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 *
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 *
 * 3. Neither the name of ChangYeob Lee (surisuri) nor the names of
 *    contributors may be used to endorse or promote products derived
 *    from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF
 * THE POSSIBILITY OF SUCH DAMAGE.
 */
package per.surisuri.trafficgate.external.security;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 입장 코드 생성·암호화·검증을 검증한다.
 *
 * @author changyeob lee(surisuri)
 * @version 1.0 2026-11-03
 */
class AdmissionSecretsTest
{
	/**
	 * 암호문이 테넌트·대상·세대·항목에 결합되는지 검증한다.
	 */
	@Test
	void ciphertextIsBoundToItsTenantTargetEpochAndEntry()
	{
		var secrets = new AdmissionSecrets("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=");
		String code = secrets.newCode();
		String ciphertext = secrets.seal(code, "tenant", "target", 7, "entry");
		assertThat(secrets.open(ciphertext, "tenant", "target", 7, "entry")).isEqualTo(code);
		assertThatThrownBy(() -> secrets.open(ciphertext, "another", "target", 7, "entry")).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(() -> secrets.open(ciphertext, "tenant", "target", 8, "entry")).isInstanceOf(
				IllegalStateException.class);
		assertThat(secrets.seal(code, "tenant", "target", 7, "entry")).isNotEqualTo(ciphertext);
	}

	/**
	 * 암호화 키가 없거나 형식이 잘못되면 코드를 암호화할 수 없는지 검증한다.
	 */
	@Test
	void absentOrMalformedEncryptionKeyCannotSealCodes()
	{
		var secrets = new AdmissionSecrets("");
		assertThat(secrets.isAvailable()).isFalse();
		assertThatThrownBy(() -> secrets.seal("code", "tenant", "target", 1, "entry")).isInstanceOf(
				IllegalStateException.class);
		assertThatThrownBy(() -> new AdmissionSecrets("not-valid-base64!")).isInstanceOf(
				IllegalArgumentException.class);
	}
}
