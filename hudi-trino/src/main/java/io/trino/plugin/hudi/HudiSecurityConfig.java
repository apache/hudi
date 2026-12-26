/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.hudi;

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.trino.plugin.hudi.HudiSecurityModule.HudiSecurity;
import jakarta.validation.constraints.NotNull;

import static io.trino.plugin.hudi.HudiSecurityModule.HudiSecurity.ALLOW_ALL;

public class HudiSecurityConfig
{
    private HudiSecurity securitySystem = ALLOW_ALL;

    @NotNull
    public HudiSecurity getSecuritySystem()
    {
        return securitySystem;
    }

    @Config("hudi.security")
    @ConfigDescription("Authorization checks for the Hudi connector")
    public HudiSecurityConfig setSecuritySystem(HudiSecurity securitySystem)
    {
        this.securitySystem = securitySystem;
        return this;
    }
}
